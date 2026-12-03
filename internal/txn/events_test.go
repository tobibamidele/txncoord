package txn

import (
	"errors"
	"testing"
	"time"
)

func created(now time.Time) Event {
	return Event{
		Type:  EventTxnCreated,
		TxnID: "t1",
		Time:  now,
		Txn: &Transaction{
			ID:    "t1",
			Steps: []Step{{Name: "reserve", Participant: "localhost:9001"}},
		},
	}
}

func TestReplayTimeoutThenRetry(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	events := []Event{
		created(now),
		TxnEvent(EventTxnStarted, "t1", now),
		StepEvent(EventStepDispatched, "t1", "reserve", now),
		StepEvent(EventStepUncertain, "t1", "reserve", now).WithError(errors.New("timeout")),
		StepEvent(EventStepDispatched, "t1", "reserve", now), // retry, same idempotency key
		StepEvent(EventStepSucceeded, "t1", "reserve", now),
		TxnEvent(EventTxnCompleted, "t1", now),
	}

	got, err := Replay(events)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateCompleted {
		t.Fatalf("state = %s, want COMPLETED", got.State)
	}
	if got.Steps[0].State != StepDone || got.Steps[0].Attempts != 2 {
		t.Fatalf("step = %+v, want DONE with 2 attempts", got.Steps[0])
	}
	if got.Version != 7 {
		t.Fatalf("version = %d, want 7", got.Version)
	}
}

func TestInvalidTransitionRejected(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	events := []Event{
		created(now),
		TxnEvent(EventTxnStarted, "t1", now),
		// Succeeding a step that was never dispatched must fail.
		StepEvent(EventStepSucceeded, "t1", "reserve", now),
	}
	_, err := Replay(events)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("err = %v, want ErrInvalidTransition", err)
	}
}
