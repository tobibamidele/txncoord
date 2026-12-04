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

func TestReplayCompensation(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	events := []Event{
		created(now),
		TxnEvent(EventTxnStarted, "t1", now),
		StepEvent(EventStepDispatched, "t1", "reserve", now),
		StepEvent(EventStepSucceeded, "t1", "reserve", now),
		TxnEvent(EventTxnCompensating, "t1", now),
		StepEvent(EventStepCompensating, "t1", "reserve", now),
		StepEvent(EventStepCompensated, "t1", "reserve", now),
		TxnEvent(EventTxnCompensated, "t1", now),
	}

	got, err := Replay(events)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateCompensated {
		t.Fatalf("state = %s, want COMPENSATED", got.State)
	}
	// Compare against the literal, not the constant: the two must not share a value.
	if got.Steps[0].State != StepState("COMPENSATED") {
		t.Fatalf("step = %q, want COMPENSATED", got.Steps[0].State)
	}
	if got.Version != 8 {
		t.Fatalf("version = %d, want 8", got.Version)
	}
}

func TestReplayStuckCompensation(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	events := []Event{
		created(now),
		TxnEvent(EventTxnStarted, "t1", now),
		StepEvent(EventStepDispatched, "t1", "reserve", now),
		StepEvent(EventStepSucceeded, "t1", "reserve", now),
		TxnEvent(EventTxnCompensating, "t1", now),
		StepEvent(EventStepCompensating, "t1", "reserve", now),
		StepEvent(EventStepCompensationRetried, "t1", "reserve", now).WithError(errors.New("still failing")),
		StepEvent(EventStepStuck, "t1", "reserve", now).WithError(errors.New("still failing")),
		TxnEvent(EventTxnStuck, "t1", now),
	}

	got, err := Replay(events)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateStuck {
		t.Fatalf("state = %s, want STUCK", got.State)
	}
	if got.Steps[0].State != StepStuck || got.Steps[0].Attempts != 2 {
		t.Fatalf("step = %+v, want STUCK with 2 attempts", got.Steps[0])
	}
	if got.Steps[0].LastError != "still failing" {
		t.Fatalf("last error = %q, want %q", got.Steps[0].LastError, "still failing")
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
