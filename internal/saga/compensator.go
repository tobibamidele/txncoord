package saga

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tobibamidele/txncoord/internal/participant"
	"github.com/tobibamidele/txncoord/internal/txn"
)

// compensate undoes every applied step in reverse order. Each undo carries its
// own idempotency key, so a crash mid-compensation is resumed by sending the
// same request again.
func (r *run) compensate(ctx context.Context) error {
	for i := len(r.t.Steps) - 1; i >= 0; i-- {
		if err := r.compensateStep(ctx, i); err != nil {
			return err
		}
	}

	for _, s := range r.t.Steps {
		if s.State == txn.StepStuck {
			return r.append(txn.TxnEvent(txn.EventTxnStuck, r.t.ID, time.Now()))
		}
	}
	return r.append(txn.TxnEvent(txn.EventTxnCompensated, r.t.ID, time.Now()))
}

func (r *run) compensateStep(ctx context.Context, i int) error {
	s := r.t.Steps[i]

	switch s.State {
	case txn.StepPending, txn.StepFailed, txn.StepCompensated, txn.StepStuck:
		// Never applied, already undone, or already given up on.
		return nil

	case txn.StepInFlight:
		// A crash left this step in flight while the transaction was already
		// aborting. Record the uncertainty, then compensate it: the
		// participant's table either undoes a real effect or tombstones a key
		// that never ran.
		if err := r.append(txn.StepEvent(txn.EventStepUncertain, r.t.ID, s.Name, time.Now()).
			WithError(errors.New("compensation found the step in flight"))); err != nil {
			return err
		}
		s = r.t.Steps[i]

	case txn.StepDone, txn.StepUncertain, txn.StepCompensating:
		// Handled below.

	default:
		return fmt.Errorf("saga: step %s is %s during compensation", s.Name, s.State)
	}

	if s.State == txn.StepDone || s.State == txn.StepUncertain {
		if err := r.renew(); err != nil {
			return err
		}
		if _, err := r.leaseStep(s); err != nil {
			return fmt.Errorf("saga: acquire step lease %s for compensation: %w", s.Name, err)
		}
		if err := r.append(txn.StepEvent(txn.EventStepCompensating, r.t.ID, s.Name, time.Now())); err != nil {
			return err
		}
		s = r.t.Steps[i]
	}

	if s.State != txn.StepCompensating {
		return fmt.Errorf("saga: step %s is %s at compensation", s.Name, s.State)
	}

	lease, err := r.leaseStep(s)
	if err != nil {
		return fmt.Errorf("saga: acquire step lease %s for compensation: %w", s.Name, err)
	}

	req := participant.Request{
		Key:     txn.IdempotencyKey(r.t.ID, s.Name, txn.PhaseCompensation),
		Ref:     txn.IdempotencyKey(r.t.ID, s.Name, txn.PhaseAction),
		Keys:    s.LockKeys,
		Token:   lease.Token,
		Payload: s.CompensationPayload,
	}

	for attempt := 0; attempt < r.c.maxAttempts; attempt++ {
		if err := r.renew(); err != nil {
			return err
		}

		resp, err := r.c.client.Compensate(ctx, s.Participant, req)
		if err == nil {
			if resp.OK {
				return r.append(txn.StepEvent(txn.EventStepCompensated, r.t.ID, s.Name, time.Now()))
			}
			// A definitive refusal is stored by the participant forever under
			// this key; retrying cannot change it.
			return r.append(txn.StepEvent(txn.EventStepStuck, r.t.ID, s.Name, time.Now()).
				WithError(errors.New(refusal(resp.Message))))
		}

		if errors.Is(err, participant.ErrStaleToken) {
			return fmt.Errorf("%w: step %s compensation", ErrLeaseLost, s.Name)
		}

		// No answer: the undo may have run. Retry with the same key.
		if aerr := r.append(txn.StepEvent(txn.EventStepCompensationRetried, r.t.ID, s.Name, time.Now()).WithError(err)); aerr != nil {
			return aerr
		}
		if werr := r.wait(ctx); werr != nil {
			return werr
		}
	}

	return r.append(txn.StepEvent(txn.EventStepStuck, r.t.ID, s.Name, time.Now()).
		WithError(errors.New("compensation attempts exhausted")))
}
