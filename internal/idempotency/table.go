package idempotency

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tobibamidele/txncoord/internal/wal"
)

// Kind says what a record is.
type Kind string

const (
	KindAction       Kind = "action"       // a forward step ran (or was definitively rejected)
	KindCompensation Kind = "compensation" // an undo ran (or there was nothing to undo)
	KindTombstone    Kind = "tombstone"    // an action was fenced off before it ever ran
)

var ErrKeyKind = errors.New("idempotency: key is already used for a different kind of record")

// Record is the remembered answer for one idempotency key. It is also the
// unit stored in the WAL, and the unit handed to the participant's Apply
// function, which must change its state using only what the record says.
type Record struct {
	Key     string    `json:"key"`
	Kind    Kind      `json:"kind"`
	Ref     string    `json:"ref,omitempty"` // for a compensation: the action key it undoes
	OK      bool      `json:"ok"`            // the answer given to the coordinator
	Effect  bool      `json:"effect"`        // true if participant state must change for this record
	Body    []byte    `json:"body,omitempty"`
	Message string    `json:"message,omitempty"`
	At      time.Time `json:"at"`
}

// Decision is what a participant's decide function returns. OK=false is a
// definitive refusal (for example "insufficient stock"), and it is remembered
// like any other answer, so a retry cannot succeed later after the
// coordinator was already told "no".
type Decision struct {
	OK      bool
	Body    []byte
	Message string
}

// Options configures a Table. Both fields are optional.
type Options struct {
	// Apply changes the participant's state for a record. It is called for
	// every record found in the log at Open, and for every new record after
	// it is durable. It runs while the table's lock is held, so calls are
	// serial and in log order. It must depend only on the record.
	Apply func(Record)

	// Now supplies timestamps. Defaults to time.Now.
	Now func() time.Time
}

// Table remembers the outcome of every key. All operations are serialized by
// one mutex, which is what makes "run at most once" true even when a retry
// arrives while the first attempt is still running: the retry simply waits
// its turn and then finds the stored answer.
type Table struct {
	mu      sync.Mutex
	log     *wal.WAL
	entries map[string]Record
	apply   func(Record)
	now     func() time.Time
}

// Open opens the log at path and replays it. Records in the log are applied
// through opts.Apply, so the caller's state must be ready before Open.
func Open(path string, opts Options) (*Table, error) {
	log, raws, err := wal.Open(path)
	if err != nil {
		return nil, err
	}

	t := &Table{
		log:     log,
		entries: make(map[string]Record),
		apply:   opts.Apply,
		now:     opts.Now,
	}
	if t.now == nil {
		t.now = time.Now
	}

	for i, raw := range raws {
		var r Record
		if err := json.Unmarshal(raw, &r); err != nil {
			log.Close()
			return nil, fmt.Errorf("idempotency: record %d: %w", i, err)
		}
		if err := validateRecord(r); err != nil {
			log.Close()
			return nil, fmt.Errorf("idempotency: record %d: %w", i, err)
		}
		if _, dup := t.entries[r.Key]; dup {
			log.Close()
			return nil, fmt.Errorf("idempotency: record %d: duplicate key %q in log", i, r.Key)
		}
		t.entries[r.Key] = r
		if t.apply != nil {
			t.apply(r)
		}
	}
	return t, nil
}

// Execute runs an action at most once per key.
//
//   - Unseen key: decide is called, its answer is made durable, then applied.
//   - Seen key: the stored answer is returned and decide is NOT called.
//   - Tombstoned key: the stored refusal is returned. The action was fenced
//     off by an earlier compensation and must never run.
//
// decide runs under the table's lock and must only look at state and choose
// an answer. It must not change state. All changes happen in Apply, after
// the answer is durable, which is what makes decision and effect atomic: a
// crash can never leave one without the other.
func (t *Table) Execute(key string, decide func() Decision) (rec Record, replayed bool, err error) {
	if key == "" {
		return Record{}, false, errors.New("idempotency: empty key")
	}
	if decide == nil {
		return Record{}, false, errors.New("idempotency: decide is required")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if existing, ok := t.entries[key]; ok {
		if existing.Kind == KindCompensation {
			return Record{}, false, fmt.Errorf("%w: %q is a %s", ErrKeyKind, key, existing.Kind)
		}
		return existing, true, nil
	}

	d := decide()
	rec = Record{
		Key:     key,
		Kind:    KindAction,
		OK:      d.OK,
		Effect:  d.OK,
		Body:    d.Body,
		Message: d.Message,
		At:      t.now(),
	}
	if err := t.commitLocked(rec); err != nil {
		return Record{}, false, err
	}
	return rec, false, nil
}

// Compensate undoes an action at most once per compensation key.
//
//   - Action ran and succeeded: undo is called with the action's record.
//   - Action was never seen: nothing is undone, but a tombstone is written on
//     actionKey so the action can never run later.
//   - Action was rejected, or already tombstoned: nothing to undo.
//
// Like decide, undo must only choose an answer. Its Body should carry
// whatever Apply needs to reverse the effect.
func (t *Table) Compensate(actionKey, compKey string, undo func(action Record) Decision) (rec Record, replayed bool, err error) {
	if actionKey == "" || compKey == "" {
		return Record{}, false, errors.New("idempotency: empty key")
	}
	if actionKey == compKey {
		return Record{}, false, errors.New("idempotency: action and compensation keys must differ")
	}
	if undo == nil {
		return Record{}, false, errors.New("idempotency: undo is required")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if existing, ok := t.entries[compKey]; ok {
		if existing.Kind != KindCompensation {
			return Record{}, false, fmt.Errorf("%w: %q is a %s", ErrKeyKind, compKey, existing.Kind)
		}
		return existing, true, nil
	}

	now := t.now()
	nothingToUndo := func(why string) Record {
		return Record{
			Key: compKey, Kind: KindCompensation, Ref: actionKey,
			OK: true, Effect: false, Message: why, At: now,
		}
	}

	action, seen := t.entries[actionKey]
	switch {
	case !seen:
		// The action may still be on its way. Block it first, then answer.
		// Tombstone goes first in the batch: if a crash leaves only a prefix,
		// the safe half (the block) is the one that survives.
		tomb := Record{
			Key: actionKey, Kind: KindTombstone, OK: false, Effect: false,
			Message: "fenced off: compensation arrived before the action", At: now,
		}
		rec = nothingToUndo("action never arrived; fenced off")
		if err := t.commitLocked(tomb, rec); err != nil {
			return Record{}, false, err
		}
		return rec, false, nil

	case action.Kind == KindCompensation:
		return Record{}, false, fmt.Errorf("%w: %q is a %s", ErrKeyKind, actionKey, action.Kind)

	case action.Kind == KindTombstone || !action.Effect:
		rec = nothingToUndo("action had no effect; nothing to undo")

	default:
		d := undo(action)
		rec = Record{
			Key: compKey, Kind: KindCompensation, Ref: actionKey,
			OK: d.OK, Effect: d.OK, Body: d.Body, Message: d.Message, At: now,
		}
	}

	if err := t.commitLocked(rec); err != nil {
		return Record{}, false, err
	}
	return rec, false, nil
}

// Get returns the stored record for a key.
func (t *Table) Get(key string) (Record, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r, ok := t.entries[key]
	return r, ok
}

// Len returns the number of remembered keys.
func (t *Table) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.entries)
}

// Close closes the underlying log.
func (t *Table) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.log.Close()
}

// commitLocked makes the records durable, and only then stores and applies
// them. If persisting fails, nothing is stored and nothing is applied, so
// the table and the participant's state stay exactly as they were.
// Caller holds t.mu.
func (t *Table) commitLocked(recs ...Record) error {
	payloads := make([][]byte, 0, len(recs))
	for _, r := range recs {
		b, err := json.Marshal(r)
		if err != nil {
			return fmt.Errorf("idempotency: encode: %w", err)
		}
		payloads = append(payloads, b)
	}
	if err := t.log.AppendBatch(payloads); err != nil {
		return fmt.Errorf("idempotency: persist: %w", err)
	}
	for _, r := range recs {
		t.entries[r.Key] = r
		if t.apply != nil {
			t.apply(r)
		}
	}
	return nil
}

func validateRecord(r Record) error {
	if r.Key == "" {
		return errors.New("record has no key")
	}
	switch r.Kind {
	case KindAction, KindCompensation, KindTombstone:
		return nil
	default:
		return fmt.Errorf("record %q has unknown kind %q", r.Key, r.Kind)
	}
}
