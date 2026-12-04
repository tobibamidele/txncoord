package saga

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tobibamidele/txncoord/internal/idempotency"
	"github.com/tobibamidele/txncoord/internal/lock"
	"github.com/tobibamidele/txncoord/internal/participant"
	"github.com/tobibamidele/txncoord/internal/store"
	"github.com/tobibamidele/txncoord/internal/txn"
)

var (
	// ErrBusy means another coordinator holds the transaction's driver lease.
	ErrBusy = errors.New("saga: transaction is held by another coordinator")

	// ErrLeaseLost means a fencing token was rejected. The caller no longer
	// owns the transaction and must stop driving it.
	ErrLeaseLost = errors.New("saga: lease lost")

	// ErrNotFound means no transaction with that id exists.
	ErrNotFound = errors.New("saga: transaction not found")

	// ErrCompensated means the transaction aborted and every completed step
	// was undone. It is a correct outcome, not a failure of the driver.
	ErrCompensated = errors.New("saga: transaction was compensated")

	// ErrStuck means compensation could not finish. An operator is required.
	ErrStuck = errors.New("saga: compensation is stuck; operator required")
)

// txnKeyPrefix namespaces the internal driver lease so it cannot collide with
// a participant resource key chosen by an application.
const txnKeyPrefix = "__txncoord/txn/"

func txnKey(id string) string { return txnKeyPrefix + id }

// Config describes one coordinator.
type Config struct {
	Store  *store.Store
	Locks  *lock.Manager
	Client participant.Client

	// Owner identifies this coordinator in leases. Two coordinators must not
	// share an owner string, or they cannot tell each other's leases apart.
	Owner string

	// LeaseTTL bounds how long a driver may be silent before another
	// coordinator can take over. Defaults to 30s.
	LeaseTTL time.Duration

	// MaxAttempts bounds retries of an uncertain action or a compensation.
	// Defaults to 3.
	MaxAttempts int

	// RetryDelay is the pause between attempts. Defaults to 100ms.
	RetryDelay time.Duration
}

// Coordinator drives transactions forward, resolves uncertain steps, and
// compensates completed work after a failure.
type Coordinator struct {
	store       *store.Store
	locks       *lock.Manager
	client      participant.Client
	owner       string
	leaseTTL    time.Duration
	maxAttempts int
	retryDelay  time.Duration
}

// New validates the wiring and applies defaults.
func New(cfg Config) (*Coordinator, error) {
	if cfg.Store == nil || cfg.Locks == nil || cfg.Client == nil {
		return nil, errors.New("saga: store, locks, and client are required")
	}
	if cfg.Owner == "" {
		return nil, errors.New("saga: owner is required")
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 100 * time.Millisecond
	}
	return &Coordinator{
		store:       cfg.Store,
		locks:       cfg.Locks,
		client:      cfg.Client,
		owner:       cfg.Owner,
		leaseTTL:    cfg.LeaseTTL,
		maxAttempts: cfg.MaxAttempts,
		retryDelay:  cfg.RetryDelay,
	}, nil
}

// Submit validates a transaction and durably records its creation.
func (c *Coordinator) Submit(t *txn.Transaction) error {
	if t == nil {
		return errors.New("saga: transaction is required")
	}
	if err := t.Validate(); err != nil {
		return fmt.Errorf("saga: invalid transaction: %w", err)
	}
	// Every step is fenced through its resource keys. A step with no keys
	// could not carry a token, so reject it before it reaches the log.
	for _, s := range t.Steps {
		if len(s.LockKeys) == 0 {
			return fmt.Errorf("saga: step %q must declare at least one lock key", s.Name)
		}
	}
	e := txn.Event{Type: txn.EventTxnCreated, TxnID: t.ID, Txn: t, Time: time.Now()}
	if err := c.store.Append(e); err != nil {
		return fmt.Errorf("saga: submit %s: %w", t.ID, err)
	}
	return nil
}

// Run drives one transaction until it reaches a terminal state.
//
// It returns nil for COMPLETED, ErrCompensated for COMPENSATED, and ErrStuck
// for STUCK. ErrBusy means another coordinator owns the driver lease.
func (c *Coordinator) Run(ctx context.Context, id string) error {
	t, ok := c.store.Get(id)
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if t.State.Terminal() {
		return outcome(t)
	}

	lease, err := c.locks.Acquire(c.owner, []string{txnKey(id)}, c.leaseTTL)
	if err != nil {
		if errors.Is(err, lock.ErrLocked) {
			return fmt.Errorf("%w: %s", ErrBusy, id)
		}
		return fmt.Errorf("saga: acquire transaction lease: %w", err)
	}

	r := &run{
		c:          c,
		t:          t,
		txnLease:   lease,
		stepLeases: make(map[string]lock.Lease),
	}
	defer r.release()

	if r.t.State == txn.StatePending {
		if err := r.append(txn.TxnEvent(txn.EventTxnStarted, id, time.Now())); err != nil {
			return err
		}
	}

	for {
		switch r.t.State {
		case txn.StateRunning:
			if err := r.forward(ctx); err != nil {
				return err
			}
		case txn.StateCompensating:
			if err := r.compensate(ctx); err != nil {
				return err
			}
		case txn.StateCompleted, txn.StateCompensated, txn.StateStuck:
			return outcome(r.t)
		default:
			return fmt.Errorf("saga: transaction %s has invalid state %q", id, r.t.State)
		}
	}
}

// run is the per-Run state: a fresh snapshot plus the leases this driver holds.
type run struct {
	c          *Coordinator
	t          *txn.Transaction
	txnLease   lock.Lease
	stepLeases map[string]lock.Lease
}

// append writes events and refreshes the snapshot from the store.
func (r *run) append(events ...txn.Event) error {
	if err := r.c.store.Append(events...); err != nil {
		return err
	}
	t, ok := r.c.store.Get(r.t.ID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, r.t.ID)
	}
	r.t = t
	return nil
}

// renew extends every lease this driver holds. A failure means the lease
// lapsed while work was in flight; the driver must stop and let recovery
// resolve the step, because a new holder may already own the resource.
func (r *run) renew() error {
	l, err := r.c.locks.Renew(r.txnLease, r.c.leaseTTL)
	if err != nil {
		return fmt.Errorf("%w: transaction lease: %v", ErrLeaseLost, err)
	}
	r.txnLease = l
	for name, old := range r.stepLeases {
		nl, err := r.c.locks.Renew(old, r.c.leaseTTL)
		if err != nil {
			return fmt.Errorf("%w: step %s lease: %v", ErrLeaseLost, name, err)
		}
		r.stepLeases[name] = nl
	}
	return nil
}

// leaseStep acquires the step's resource keys once per Run.
func (r *run) leaseStep(s txn.Step) (lock.Lease, error) {
	if l, ok := r.stepLeases[s.Name]; ok {
		return l, nil
	}
	l, err := r.c.locks.Acquire(r.c.owner, s.LockKeys, r.c.leaseTTL)
	if err != nil {
		return lock.Lease{}, err
	}
	r.stepLeases[s.Name] = l
	return l, nil
}

func (r *run) release() {
	for name, l := range r.stepLeases {
		_ = r.c.locks.Release(l)
		delete(r.stepLeases, name)
	}
	_ = r.c.locks.Release(r.txnLease)
}

func (r *run) wait(ctx context.Context) error {
	t := time.NewTimer(r.c.retryDelay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// forward executes steps in order. It returns when the transaction leaves
// RUNNING, or when every step is DONE.
func (r *run) forward(ctx context.Context) error {
	for i := range r.t.Steps {
		if err := r.driveStep(ctx, i); err != nil {
			return err
		}
		if r.t.State != txn.StateRunning {
			return nil
		}
	}

	allDone := true
	for _, s := range r.t.Steps {
		switch s.State {
		case txn.StepDone:
		case txn.StepFailed:
			allDone = false
		default:
			return fmt.Errorf("saga: txn %s step %s is %s after forward run", r.t.ID, s.Name, s.State)
		}
	}
	if !allDone {
		return r.append(txn.TxnEvent(txn.EventTxnCompensating, r.t.ID, time.Now()))
	}
	return r.append(txn.TxnEvent(txn.EventTxnCompleted, r.t.ID, time.Now()))
}

// driveStep brings one step to DONE, FAILED, or a transaction-level abort.
func (r *run) driveStep(ctx context.Context, i int) error {
	s := r.t.Steps[i]
	switch s.State {
	case txn.StepDone, txn.StepFailed:
		return nil
	case txn.StepPending:
		return r.dispatch(ctx, i)
	case txn.StepInFlight:
		// We are looking at a step that was in flight when a previous driver
		// died. The outcome is unknown, and the log must say so.
		if err := r.append(txn.StepEvent(txn.EventStepUncertain, r.t.ID, s.Name, time.Now()).
			WithError(errors.New("coordinator restarted while the step was in flight"))); err != nil {
			return err
		}
		return r.resolve(ctx, i)
	case txn.StepUncertain:
		return r.resolve(ctx, i)
	default:
		return fmt.Errorf("saga: step %s is %s during forward run", s.Name, s.State)
	}
}

// dispatch logs the intent, sends the action, and records the outcome.
func (r *run) dispatch(ctx context.Context, i int) error {
	s := r.t.Steps[i]

	if err := r.renew(); err != nil {
		return err
	}
	lease, err := r.leaseStep(s)
	if err != nil {
		return fmt.Errorf("saga: acquire step lease %s: %w", s.Name, err)
	}
	if err := r.append(txn.StepEvent(txn.EventStepDispatched, r.t.ID, s.Name, time.Now())); err != nil {
		return err
	}

	resp, err := r.c.client.Action(ctx, s.Participant, participant.Request{
		Key:     txn.IdempotencyKey(r.t.ID, s.Name, txn.PhaseAction),
		Keys:    s.LockKeys,
		Token:   lease.Token,
		Payload: s.Payload,
	})
	return r.record(ctx, i, resp, err)
}

// record classifies one answer. The three outcomes are the heart of the
// protocol: success, definitive refusal, and no answer at all.
func (r *run) record(ctx context.Context, i int, resp participant.Response, err error) error {
	s := r.t.Steps[i]
	now := time.Now()

	if err != nil {
		if errors.Is(err, participant.ErrStaleToken) {
			return fmt.Errorf("%w: step %s", ErrLeaseLost, s.Name)
		}
		// No answer. It may or may not have run; log the uncertainty and try
		// to resolve it without ever assuming failure.
		if aerr := r.append(txn.StepEvent(txn.EventStepUncertain, r.t.ID, s.Name, now).WithError(err)); aerr != nil {
			return aerr
		}
		return r.resolve(ctx, i)
	}

	if resp.OK {
		return r.append(txn.StepEvent(txn.EventStepSucceeded, r.t.ID, s.Name, now))
	}
	return r.append(
		txn.StepEvent(txn.EventStepFailed, r.t.ID, s.Name, now).WithError(errors.New(refusal(resp.Message))),
		txn.TxnEvent(txn.EventTxnCompensating, r.t.ID, now),
	)
}

// resolve answers "did the uncertain step run?" without guessing. Inquiry is
// tried first because it is cheap and definitive; a retry with the same key is
// safe because the participant deduplicates.
func (r *run) resolve(ctx context.Context, i int) error {
	s := r.t.Steps[i]
	key := txn.IdempotencyKey(r.t.ID, s.Name, txn.PhaseAction)

	// Recovery reaches here without having dispatched the step in this
	// process, so the resource lease may not be held yet. A retry must carry
	// a real token; token zero is not a fence.
	if _, err := r.leaseStep(s); err != nil {
		return fmt.Errorf("saga: acquire step lease %s: %w", s.Name, err)
	}

	for attempt := 0; attempt < r.c.maxAttempts; attempt++ {
		if err := r.renew(); err != nil {
			return err
		}

		rec, found, err := r.c.client.Inquire(ctx, s.Participant, key)
		if err == nil && found {
			return r.finishFromRecord(i, rec)
		}

		if err := r.renew(); err != nil {
			return err
		}
		if err := r.append(txn.StepEvent(txn.EventStepDispatched, r.t.ID, s.Name, time.Now())); err != nil {
			return err
		}

		resp, err := r.c.client.Action(ctx, s.Participant, participant.Request{
			Key:     key,
			Keys:    s.LockKeys,
			Token:   r.stepLeases[s.Name].Token,
			Payload: s.Payload,
		})
		if err != nil {
			if errors.Is(err, participant.ErrStaleToken) {
				return fmt.Errorf("%w: step %s", ErrLeaseLost, s.Name)
			}
			if aerr := r.append(txn.StepEvent(txn.EventStepUncertain, r.t.ID, s.Name, time.Now()).WithError(err)); aerr != nil {
				return aerr
			}
			if werr := r.wait(ctx); werr != nil {
				return werr
			}
			continue
		}

		if resp.OK {
			return r.append(txn.StepEvent(txn.EventStepSucceeded, r.t.ID, s.Name, time.Now()))
		}
		return r.append(
			txn.StepEvent(txn.EventStepFailed, r.t.ID, s.Name, time.Now()).WithError(errors.New(refusal(resp.Message))),
			txn.TxnEvent(txn.EventTxnCompensating, r.t.ID, time.Now()),
		)
	}

	// Retries exhausted. Abort: compensation will either undo the effect or
	// tombstone the key so a delayed request can never run it later.
	return r.append(txn.TxnEvent(txn.EventTxnCompensating, r.t.ID, time.Now()))
}

func (r *run) finishFromRecord(i int, rec idempotency.Record) error {
	s := r.t.Steps[i]
	now := time.Now()
	if rec.OK {
		return r.append(txn.StepEvent(txn.EventStepSucceeded, r.t.ID, s.Name, now))
	}
	return r.append(
		txn.StepEvent(txn.EventStepFailed, r.t.ID, s.Name, now).WithError(errors.New(refusal(rec.Message))),
		txn.TxnEvent(txn.EventTxnCompensating, r.t.ID, now),
	)
}

func refusal(msg string) string {
	if msg == "" {
		return "participant refused the operation"
	}
	return msg
}

func outcome(t *txn.Transaction) error {
	switch t.State {
	case txn.StateCompleted:
		return nil
	case txn.StateCompensated:
		return fmt.Errorf("%w: %s", ErrCompensated, t.ID)
	case txn.StateStuck:
		return fmt.Errorf("%w: %s", ErrStuck, t.ID)
	default:
		return fmt.Errorf("saga: transaction %s is not terminal (%s)", t.ID, t.State)
	}
}
