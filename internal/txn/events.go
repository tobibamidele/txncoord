package txn

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// EventType names a fact that happened to a transaction.
type EventType string

const (
	EventTxnCreated      EventType = "TXN_CREATED"
	EventTxnStarted      EventType = "TXN_STARTED"
	EventTxnCompleted    EventType = "TXN_COMPLETED"
	EventTxnCompensating EventType = "TXN_COMPENSATING"
	EventTxnCompensated  EventType = "TXN_COMPENSATED"
	EventTxnStuck        EventType = "TXN_STUCK"

	EventStepDispatched          EventType = "STEP_DISPATCHED"           // request about to be sent
	EventStepSucceeded           EventType = "STEP_SUCCEEDED"            // participant confirmed
	EventStepFailed              EventType = "STEP_FAILED"               // participant confirmed it did NOT happen
	EventStepUncertain           EventType = "STEP_UNCERTAIN"            // timeout or crash mid-flight
	EventStepCompensating        EventType = "STEP_COMPENSATING"         // undo begins
	EventStepCompensationRetried EventType = "STEP_COMPENSATION_RETRIED" // undo attempt failed, trying again
	EventStepCompensated         EventType = "STEP_COMPENSATED"          // undo confirmed
	EventStepStuck               EventType = "STEP_STUCK"                // undo gave up
)

var (
	ErrUnknownEvent  = errors.New("unknown event type")
	ErrAlreadyExists = errors.New("transaction already created")
	ErrNotCreated    = errors.New("transaction not created yet")
	ErrWrongTxn      = errors.New("event belongs to a different transaction")
)

// Event is one immutable fact. Time is supplied by whoever creates the event,
// never read inside Apply, so replaying the same events always gives the
// same state on every machine.
type Event struct {
	Type  EventType    `json:"type"`
	TxnID string       `json:"txn_id"`
	Step  string       `json:"step,omitempty"`
	Error string       `json:"error,omitempty"`
	Txn   *Transaction `json:"txn,omitempty"` // only for EventTxnCreated
	Time  time.Time    `json:"time"`
}

// TxnEvent builds an event about the whole transaction.
func TxnEvent(typ EventType, txnID string, now time.Time) Event {
	return Event{Type: typ, TxnID: txnID, Time: now}
}

// StepEvent builds an event about one step.
func StepEvent(typ EventType, txnID, step string, now time.Time) Event {
	return Event{Type: typ, TxnID: txnID, Step: step, Time: now}
}

// WithError returns a copy of the event carrying an error message.
func (e Event) WithError(err error) Event {
	if err != nil {
		e.Error = err.Error()
	}
	return e
}

// Marshal encodes the event for the WAL.
func (e Event) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

// UnmarshalEvent decodes an event read back from the WAL.
func UnmarshalEvent(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	return e, nil
}

// Apply folds one event into the transaction. It is deterministic: the same
// events in the same order always produce the same result. If the event is
// invalid, the transaction is left unchanged in state and Version is not bumped.
func (t *Transaction) Apply(e Event) error {
	if err := t.apply(e); err != nil {
		return err
	}
	t.Version++
	t.UpdatedAt = e.Time
	return nil
}

func (t *Transaction) apply(e Event) error {
	if e.Type == EventTxnCreated {
		return t.applyCreated(e)
	}
	if t.ID == "" {
		return ErrNotCreated
	}
	if e.TxnID != t.ID {
		return fmt.Errorf("%w: have %s, event for %s", ErrWrongTxn, t.ID, e.TxnID)
	}

	switch e.Type {
	case EventTxnStarted:
		return t.SetState(StateRunning)
	case EventTxnCompleted:
		return t.SetState(StateCompleted)
	case EventTxnCompensating:
		return t.SetState(StateCompensating)
	case EventTxnCompensated:
		return t.SetState(StateCompensated)
	case EventTxnStuck:
		return t.SetState(StateStuck)
	}

	// Everything below is about one step.
	i := t.StepIndex(e.Step)
	if i < 0 {
		return fmt.Errorf("event %s: unknown step %q", e.Type, e.Step)
	}
	s := &t.Steps[i]

	switch e.Type {
	case EventStepDispatched:
		if err := t.SetStepState(i, StepInFlight); err != nil {
			return err
		}
		s.Attempts++
	case EventStepSucceeded:
		if err := t.SetStepState(i, StepDone); err != nil {
			return err
		}
		s.LastError = ""
	case EventStepFailed:
		if err := t.SetStepState(i, StepFailed); err != nil {
			return err
		}
		s.LastError = e.Error
	case EventStepUncertain:
		if err := t.SetStepState(i, StepUncertain); err != nil {
			return err
		}
		s.LastError = e.Error
	case EventStepCompensating:
		if err := t.SetStepState(i, StepCompensating); err != nil {
			return err
		}
		s.Attempts = 1 // attempts now count compensation tries
	case EventStepCompensationRetried:
		// A retry is not a state change: the step stays Compensating.
		if s.State != StepCompensating {
			return fmt.Errorf("%w: step %s retry while %s", ErrInvalidTransition, s.Name, s.State)
		}
		s.Attempts++
		s.LastError = e.Error
	case EventStepCompensated:
		if err := t.SetStepState(i, StepCompensated); err != nil {
			return err
		}
		s.LastError = ""
	case EventStepStuck:
		if err := t.SetStepState(i, StepStuck); err != nil {
			return err
		}
		s.LastError = e.Error
	default:
		return fmt.Errorf("%w: %q", ErrUnknownEvent, e.Type)
	}
	return nil
}

func (t *Transaction) applyCreated(e Event) error {
	if t.ID != "" {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, t.ID)
	}
	if e.Txn == nil {
		return errors.New("created event has no transaction")
	}
	if err := e.Txn.Validate(); err != nil {
		return err
	}
	if e.TxnID != e.Txn.ID {
		return fmt.Errorf("%w: event %s, body %s", ErrWrongTxn, e.TxnID, e.Txn.ID)
	}

	// Copy so later changes never alias the event's own data.
	steps := make([]Step, len(e.Txn.Steps))
	copy(steps, e.Txn.Steps)
	for i := range steps {
		steps[i].State = StepPending
		steps[i].Attempts = 0
		steps[i].LastError = ""
	}

	t.ID = e.Txn.ID
	t.Steps = steps
	t.State = StatePending
	t.CreatedAt = e.Time
	return nil
}

// Replay rebuilds a transaction from its full event history.
func Replay(events []Event) (*Transaction, error) {
	if len(events) == 0 {
		return nil, errors.New("no events to replay")
	}
	t := &Transaction{}
	for i, e := range events {
		if err := t.Apply(e); err != nil {
			return nil, fmt.Errorf("replay event %d (%s): %w", i, e.Type, err)
		}
	}
	return t, nil
}
