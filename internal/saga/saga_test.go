package saga

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tobibamidele/txncoord/internal/idempotency"
	"github.com/tobibamidele/txncoord/internal/lock"
	"github.com/tobibamidele/txncoord/internal/participant"
	"github.com/tobibamidele/txncoord/internal/store"
	"github.com/tobibamidele/txncoord/internal/txn"
)

// ledger is a participant application: a balance that moves by the action
// amount and moves back by the compensation amount. Apply rebuilds the balance
// from records alone, so replay is safe.
type ledger struct {
	mu      sync.Mutex
	balance int
	undoOK  bool
}

func newLedger() *ledger { return &ledger{undoOK: true} }

func (l *ledger) Decide(key string, payload []byte) idempotency.Decision {
	amount, err := strconv.Atoi(string(payload))
	if err != nil || amount < 0 {
		return idempotency.Decision{OK: false, Message: "amount must be a non-negative integer"}
	}
	return idempotency.Decision{OK: true, Body: payload}
}

func (l *ledger) Undo(action idempotency.Record, payload []byte) idempotency.Decision {
	if !l.undoOK {
		return idempotency.Decision{OK: false, Message: "undo refused"}
	}
	return idempotency.Decision{OK: true, Body: action.Body}
}

func (l *ledger) Apply(rec idempotency.Record) {
	if !rec.Effect {
		return
	}
	amount, err := strconv.Atoi(string(rec.Body))
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	switch rec.Kind {
	case idempotency.KindAction:
		l.balance += amount
	case idempotency.KindCompensation:
		l.balance -= amount
	}
}

func (l *ledger) Balance() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.balance
}

type fixture struct {
	store   *store.Store
	locks   *lock.Manager
	client  participant.Client
	raw     participant.Client
	coord   *Coordinator
	ledgers []*ledger
	urls    []string
}

func newFixture(t *testing.T, participants int, mutate func(*Config)) *fixture {
	t.Helper()

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "store.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	mgr := lock.NewManager(lock.SystemClock(), uint64(time.Now().UnixNano()))

	ledgers := make([]*ledger, participants)
	urls := make([]string, participants)
	for i := 0; i < participants; i++ {
		l := newLedger()
		table, err := participant.OpenTable(filepath.Join(dir, fmt.Sprintf("participant-%d.wal", i)), l)
		if err != nil {
			t.Fatal(err)
		}
		h, err := participant.NewHandler(l, table, lock.NewFence())
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(func() {
			srv.Close()
			table.Close()
		})
		ledgers[i] = l
		urls[i] = srv.URL
	}

	raw := participant.NewHTTPClient(nil)
	cfg := Config{
		Store:       st,
		Locks:       mgr,
		Client:      raw,
		Owner:       "coordinator-1",
		LeaseTTL:    5 * time.Second,
		MaxAttempts: 2,
		RetryDelay:  5 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	coord, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	return &fixture{
		store:   st,
		locks:   mgr,
		client:  cfg.Client,
		raw:     raw,
		coord:   coord,
		ledgers: ledgers,
		urls:    urls,
	}
}

func step(name, addr, payload, key string) txn.Step {
	return txn.Step{
		Name:                name,
		Participant:         addr,
		Payload:             []byte(payload),
		CompensationPayload: []byte(payload),
		LockKeys:            []string{key},
	}
}

func newTxn(id string, steps ...txn.Step) *txn.Transaction {
	return &txn.Transaction{ID: id, Steps: steps}
}

func (f *fixture) submit(t *testing.T, tr *txn.Transaction) {
	t.Helper()
	if err := f.coord.Submit(tr); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) mustGet(t *testing.T, id string) *txn.Transaction {
	t.Helper()
	got, ok := f.store.Get(id)
	if !ok {
		t.Fatalf("transaction %q not found", id)
	}
	return got
}

func TestSubmitRejectsStepWithoutLockKeys(t *testing.T) {
	f := newFixture(t, 1, nil)
	tr := newTxn("t1", txn.Step{Name: "reserve", Participant: f.urls[0], Payload: []byte("1")})

	if err := f.coord.Submit(tr); err == nil {
		t.Fatal("Submit accepted a step with no lock keys")
	}
	if _, ok := f.store.Get("t1"); ok {
		t.Fatal("a rejected transaction must not be persisted")
	}
}

func TestRunCompletesAllStepsAndReleasesLeases(t *testing.T) {
	f := newFixture(t, 2, nil)
	tr := newTxn("t1",
		step("reserve", f.urls[0], "10", "account-a"),
		step("charge", f.urls[1], "4", "account-b"),
	)
	f.submit(t, tr)

	if err := f.coord.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}

	got := f.mustGet(t, "t1")
	if got.State != txn.StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got.State)
	}
	for _, s := range got.Steps {
		if s.State != txn.StepDone {
			t.Fatalf("step %s = %s, want DONE", s.Name, s.State)
		}
	}
	if a, b := f.ledgers[0].Balance(), f.ledgers[1].Balance(); a != 10 || b != 4 {
		t.Fatalf("balances = %d, %d; want 10, 4", a, b)
	}
	for _, key := range []string{"account-a", "account-b", txnKey("t1")} {
		if _, _, held := f.locks.Holder(key); held {
			t.Fatalf("key %q is still held after completion", key)
		}
	}
}

func TestDefinitiveFailureCompensatesCompletedSteps(t *testing.T) {
	f := newFixture(t, 2, nil)
	tr := newTxn("t1",
		step("reserve", f.urls[0], "10", "account-a"),
		step("charge", f.urls[1], "-1", "account-b"),
	)
	f.submit(t, tr)

	err := f.coord.Run(context.Background(), "t1")
	if !errors.Is(err, ErrCompensated) {
		t.Fatalf("err = %v, want ErrCompensated", err)
	}

	got := f.mustGet(t, "t1")
	if got.State != txn.StateCompensated {
		t.Fatalf("state = %s, want COMPENSATED", got.State)
	}
	if got.Steps[0].State != txn.StepCompensated {
		t.Fatalf("step reserve = %s, want COMPENSATED", got.Steps[0].State)
	}
	if got.Steps[1].State != txn.StepFailed {
		t.Fatalf("step charge = %s, want FAILED", got.Steps[1].State)
	}
	if a := f.ledgers[0].Balance(); a != 0 {
		t.Fatalf("balance = %d, want 0 after compensation", a)
	}
}

// flakyClient injects the two failure modes that matter: the action ran but
// the answer was lost, and the action never reached the participant.
type flakyClient struct {
	participant.Client
	key           string
	dropResponse  bool
	neverSend     bool
	alwaysUnknown bool

	mu    sync.Mutex
	calls int
}

func (f *flakyClient) Action(ctx context.Context, addr string, req participant.Request) (participant.Response, error) {
	if req.Key != f.key {
		return f.Client.Action(ctx, addr, req)
	}
	f.mu.Lock()
	n := f.calls
	f.calls++
	f.mu.Unlock()

	if f.neverSend && n == 0 {
		return participant.Response{}, participant.ErrNoAnswer
	}
	resp, err := f.Client.Action(ctx, addr, req)
	if err != nil {
		return resp, err
	}
	if f.dropResponse && n == 0 {
		return participant.Response{}, participant.ErrNoAnswer
	}
	if f.alwaysUnknown {
		return participant.Response{}, participant.ErrNoAnswer
	}
	return resp, nil
}

func (f *flakyClient) Inquire(ctx context.Context, addr, key string) (idempotency.Record, bool, error) {
	if f.alwaysUnknown && key == f.key {
		return idempotency.Record{}, false, participant.ErrNoAnswer
	}
	return f.Client.Inquire(ctx, addr, key)
}

func TestLostResponseIsResolvedByInquiryWithoutDoubleApply(t *testing.T) {
	key := txn.IdempotencyKey("t1", "reserve", txn.PhaseAction)
	f := newFixture(t, 1, func(c *Config) {
		c.Client = &flakyClient{Client: c.Client, key: key, dropResponse: true}
	})
	f.submit(t, newTxn("t1", step("reserve", f.urls[0], "10", "account")))

	if err := f.coord.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got)
	}
	if balance := f.ledgers[0].Balance(); balance != 10 {
		t.Fatalf("balance = %d, want 10 (applied once)", balance)
	}
}

func TestLostRequestIsRetriedWithTheSameKey(t *testing.T) {
	key := txn.IdempotencyKey("t1", "reserve", txn.PhaseAction)
	f := newFixture(t, 1, func(c *Config) {
		c.Client = &flakyClient{Client: c.Client, key: key, neverSend: true}
	})
	f.submit(t, newTxn("t1", step("reserve", f.urls[0], "10", "account")))

	if err := f.coord.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got)
	}
	if balance := f.ledgers[0].Balance(); balance != 10 {
		t.Fatalf("balance = %d, want 10", balance)
	}
}

func TestUnresolvedStepAbortsAndCompensates(t *testing.T) {
	key := txn.IdempotencyKey("t1", "charge", txn.PhaseAction)
	f := newFixture(t, 2, func(c *Config) {
		c.MaxAttempts = 2
		c.Client = &flakyClient{Client: c.Client, key: key, alwaysUnknown: true}
	})
	f.submit(t, newTxn("t1",
		step("reserve", f.urls[0], "10", "account-a"),
		step("charge", f.urls[1], "4", "account-b"),
	))

	err := f.coord.Run(context.Background(), "t1")
	if !errors.Is(err, ErrCompensated) {
		t.Fatalf("err = %v, want ErrCompensated", err)
	}
	got := f.mustGet(t, "t1")
	if got.State != txn.StateCompensated {
		t.Fatalf("state = %s, want COMPENSATED", got.State)
	}
	if got.Steps[1].State != txn.StepCompensated {
		t.Fatalf("charge = %s, want COMPENSATED (undo or tombstone)", got.Steps[1].State)
	}
	if a, b := f.ledgers[0].Balance(), f.ledgers[1].Balance(); a != 0 || b != 0 {
		t.Fatalf("balances = %d, %d; want 0, 0", a, b)
	}
}

type staleClient struct {
	participant.Client
}

func (staleClient) Action(context.Context, string, participant.Request) (participant.Response, error) {
	return participant.Response{}, participant.ErrStaleToken
}

func TestStaleTokenStopsDrivingWithoutMarkingFailed(t *testing.T) {
	f := newFixture(t, 1, func(c *Config) {
		c.Client = staleClient{Client: c.Client}
	})
	f.submit(t, newTxn("t1", step("reserve", f.urls[0], "10", "account")))

	err := f.coord.Run(context.Background(), "t1")
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("err = %v, want ErrLeaseLost", err)
	}
	got := f.mustGet(t, "t1")
	if got.State != txn.StateRunning {
		t.Fatalf("state = %s, want RUNNING", got.State)
	}
	if got.Steps[0].State != txn.StepInFlight {
		t.Fatalf("step = %s, want IN_FLIGHT", got.Steps[0].State)
	}
}

func TestRecoverResolvesInFlightStep(t *testing.T) {
	f := newFixture(t, 1, nil)
	tr := newTxn("t1", step("reserve", f.urls[0], "10", "account"))
	now := time.Now()
	if err := f.store.Append(
		txn.Event{Type: txn.EventTxnCreated, TxnID: "t1", Txn: tr, Time: now},
		txn.TxnEvent(txn.EventTxnStarted, "t1", now),
		txn.StepEvent(txn.EventStepDispatched, "t1", "reserve", now),
	); err != nil {
		t.Fatal(err)
	}

	// The action did run, but the coordinator died before recording the answer.
	key := txn.IdempotencyKey("t1", "reserve", txn.PhaseAction)
	if _, err := f.raw.Action(context.Background(), f.urls[0], participant.Request{
		Key: key, Keys: []string{"account"}, Token: 1, Payload: []byte("10"),
	}); err != nil {
		t.Fatal(err)
	}

	if err := f.coord.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got)
	}
	if balance := f.ledgers[0].Balance(); balance != 10 {
		t.Fatalf("balance = %d, want 10 (no double apply)", balance)
	}
}

func TestRecoverRetriesInFlightStepThatNeverRan(t *testing.T) {
	f := newFixture(t, 1, nil)
	tr := newTxn("t1", step("reserve", f.urls[0], "10", "account"))
	now := time.Now()
	if err := f.store.Append(
		txn.Event{Type: txn.EventTxnCreated, TxnID: "t1", Txn: tr, Time: now},
		txn.TxnEvent(txn.EventTxnStarted, "t1", now),
		txn.StepEvent(txn.EventStepDispatched, "t1", "reserve", now),
	); err != nil {
		t.Fatal(err)
	}

	// The request never reached the participant. Recovery must re-acquire the
	// resource lease and retry with a real fencing token.
	if err := f.coord.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got)
	}
	if balance := f.ledgers[0].Balance(); balance != 10 {
		t.Fatalf("balance = %d, want 10", balance)
	}
}

func TestRecoverResumesCompensation(t *testing.T) {
	f := newFixture(t, 1, nil)
	tr := newTxn("t1", step("reserve", f.urls[0], "10", "account"))
	now := time.Now()
	if err := f.store.Append(
		txn.Event{Type: txn.EventTxnCreated, TxnID: "t1", Txn: tr, Time: now},
		txn.TxnEvent(txn.EventTxnStarted, "t1", now),
		txn.StepEvent(txn.EventStepDispatched, "t1", "reserve", now),
		txn.StepEvent(txn.EventStepSucceeded, "t1", "reserve", now),
		txn.TxnEvent(txn.EventTxnCompensating, "t1", now),
		txn.StepEvent(txn.EventStepCompensating, "t1", "reserve", now),
	); err != nil {
		t.Fatal(err)
	}

	key := txn.IdempotencyKey("t1", "reserve", txn.PhaseAction)
	if _, err := f.raw.Action(context.Background(), f.urls[0], participant.Request{
		Key: key, Keys: []string{"account"}, Token: 1, Payload: []byte("10"),
	}); err != nil {
		t.Fatal(err)
	}

	if err := f.coord.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StateCompensated {
		t.Fatalf("state = %s, want COMPENSATED", got)
	}
	if balance := f.ledgers[0].Balance(); balance != 0 {
		t.Fatalf("balance = %d, want 0", balance)
	}
}

func TestRunRefusesTransactionHeldByAnotherCoordinator(t *testing.T) {
	f := newFixture(t, 1, nil)
	f.submit(t, newTxn("t1", step("reserve", f.urls[0], "10", "account")))

	if _, err := f.locks.Acquire("other-coordinator", []string{txnKey("t1")}, time.Minute); err != nil {
		t.Fatal(err)
	}
	err := f.coord.Run(context.Background(), "t1")
	if !errors.Is(err, ErrBusy) {
		t.Fatalf("err = %v, want ErrBusy", err)
	}
	if got := f.mustGet(t, "t1").State; got != txn.StatePending {
		t.Fatalf("state = %s, want PENDING (nothing should have run)", got)
	}
}

func TestRefusedCompensationEndsStuck(t *testing.T) {
	f := newFixture(t, 2, nil)
	f.ledgers[0].undoOK = false
	f.submit(t, newTxn("t1",
		step("reserve", f.urls[0], "10", "account-a"),
		step("charge", f.urls[1], "-1", "account-b"),
	))

	err := f.coord.Run(context.Background(), "t1")
	if !errors.Is(err, ErrStuck) {
		t.Fatalf("err = %v, want ErrStuck", err)
	}
	got := f.mustGet(t, "t1")
	if got.State != txn.StateStuck {
		t.Fatalf("state = %s, want STUCK", got.State)
	}
	if got.Steps[0].State != txn.StepStuck {
		t.Fatalf("reserve = %s, want STUCK", got.Steps[0].State)
	}
	if balance := f.ledgers[0].Balance(); balance != 10 {
		t.Fatalf("balance = %d, want 10 (undo was refused)", balance)
	}
}
