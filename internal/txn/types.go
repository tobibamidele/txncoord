package txn

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// State is the lifecycle of the whole transaction.
type State string

const (
	StatePending      State = "PENDING"      // created, nothing running yet
	StateRunning      State = "RUNNING"      // executing steps forward
	StateCompleted    State = "COMPLETED"    // every step done
	StateCompensating State = "COMPENSATING" // undoing completed steps
	StateCompensated  State = "COMPENSATED"  // everything undone
	StateStuck        State = "STUCK"        // compensation failed; human needed
)

// Terminal reports whether no further automatic work will happen.
func (s State) Terminal() bool {
	return s == StateCompleted || s == StateCompensated || s == StateStuck
}

// StepState is the lifecycle of a single step.
type StepState string

const (
	StepPending      StepState = "PENDING"
	StepInFlight     StepState = "IN_FLIGHT"    // request sent, no answer yet
	StepDone         StepState = "DONE"         // participant confirmed success
	StepFailed       StepState = "FAILED"       // participant confirmed it did NOT succeed
	StepUncertain    StepState = "UNCERTAIN"    // timeout: it may or may not have succeeded
	StepCompensating StepState = "COMPENSATING" // undo in progress
	StepCompensated  StepState = "COMPENSATED"  // undo confirmed
	StepStuck        StepState = "STUCK"        // undo kept failing
)

// Phase says which half of a step an idempotency key belongs to.
type Phase string

const (
	PhaseAction       Phase = "action"
	PhaseCompensation Phase = "compensate"
)

var ErrInvalidTransition = errors.New("invalid state transition")

var txnTransitions = map[State][]State{
	StatePending:      {StateRunning},
	StateRunning:      {StateCompleted, StateCompensating},
	StateCompensating: {StateCompensated, StateStuck},
	// COMPLETED, COMPENSATED, and STUCK are terminal.
}

var stepTransitions = map[StepState][]StepState{
	StepPending:  {StepInFlight},
	StepInFlight: {StepDone, StepFailed, StepUncertain},
	// Uncertain is resolved by: retry (same key), inquiry result, or abort.
	StepUncertain:    {StepInFlight, StepDone, StepFailed, StepCompensating},
	StepDone:         {StepCompensating},
	StepCompensating: {StepCompensated, StepStuck},
	// FAILED, COMPENSATED, STUCK are terminal for a step
}

func allowed[T comparable](table map[T][]T, from, to T) bool {
	for _, t := range table[from] {
		if t == to {
			return true
		}
	}
	return false
}

// Step is one unit of work on one participant, plus how to undo it.
type Step struct {
	Name                string    `json:"name"`
	Participant         string    `json:"participant"` // address, e.g. "localhost:9001"
	Payload             []byte    `json:"payload"`
	CompensationPayload []byte    `json:"compensation_payload"`
	LockKeys            []string  `json:"lock_keys"` // resources this step touches
	State               StepState `json:"state"`
	Attempts            int       `json:"attempts"`
	LastError           string    `json:"last_error,omitempty"`
}

// Transaction is an ordered list of steps run as a saga.
type Transaction struct {
	ID        string    `json:"id"`
	Steps     []Step    `json:"steps"`
	State     State     `json:"state"`
	Version   uint64    `json:"version"` // number of events applied
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// IdempotencyKey is deterministic: the same (txn, step, phase) always yields
// the same key, so a retry after a timeout is recognizable to the participant
func IdempotencyKey(txnID, step string, phase Phase) string {
	return fmt.Sprintf("%s/%s/%s", txnID, step, phase)
}

// Validate checks a transaction before it is accepted
func (t *Transaction) Validate() error {
	if t.ID == "" || strings.Contains(t.ID, "/") {
		return errors.New("transaction id must be non-empty and must not contain '/'")
	}
	if len(t.Steps) == 0 {
		return errors.New("transaction needs at least one step")
	}
	seen := make(map[string]bool, len(t.Steps))
	for i, s := range t.Steps {
		if s.Name == "" || strings.Contains(s.Name, "/") {
			return fmt.Errorf("step %d: name must be non-empty and must not contain '/'", i)
		}
		if seen[s.Name] {
			return fmt.Errorf("step %d: duplicate step name %q", i, s.Name)
		}
		seen[s.Name] = true
		if s.Participant == "" {
			return fmt.Errorf("step %q: participant is required", s.Name)
		}
	}
	return nil
}

// StepIndex returns the index of the named step or -1
func (t *Transaction) StepIndex(name string) int {
	for i := range t.Steps {
		if t.Steps[i].Name == name {
			return i
		}
	}
	return -1
}

// SetState moves the transaction, enforcing the transition table
func (t *Transaction) SetState(to State) error {
	if !allowed(txnTransitions, t.State, to) {
		return fmt.Errorf("%w: txn %s %s -> %s", ErrInvalidTransition, t.ID, t.State, to)
	}
	t.State = to
	return nil
}

// SetStepState moves one step, enforcing the transition table.
func (t *Transaction) SetStepState(i int, to StepState) error {
	if i < 0 || i >= len(t.Steps) {
		return fmt.Errorf("step index %d out of range", i)
	}
	s := &t.Steps[i]
	if !allowed(stepTransitions, s.State, to) {
		return fmt.Errorf("%w: step %s %s -> %s", ErrInvalidTransition, s.Name, s.State, to)
	}
	s.State = to
	return nil
}
