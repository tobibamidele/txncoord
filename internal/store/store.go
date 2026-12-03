package store

import (
	"fmt"
	"sort"
	"sync"

	"github.com/tobibamidele/txncoord/internal/txn"
	"github.com/tobibamidele/txncoord/internal/wal"
)

// Store is the durable home of every coordinator decision. The WAL is the
// source of truth; the map is just a cache of "what replaying the WAL gives".
type Store struct {
	mu   sync.RWMutex
	log  *wal.WAL
	txns map[string]*txn.Transaction
}

// Open opens the log at path and replays every event in it.
func Open(path string) (*Store, error) {
	log, records, err := wal.Open(path)
	if err != nil {
		return nil, err
	}

	s := &Store{log: log, txns: make(map[string]*txn.Transaction)}

	for i, rec := range records {
		e, err := txn.UnmarshalEvent(rec)
		if err != nil {
			log.Close()
			return nil, fmt.Errorf("store: record %d: %w", i, err)
		}
		t, ok := s.txns[e.TxnID]
		if !ok {
			t = &txn.Transaction{}
			s.txns[e.TxnID] = t
		}
		if err := t.Apply(e); err != nil {
			// The log passed its checksums but holds an event that cannot
			// apply. Guessing here would hide a real bug, so refuse to start.
			log.Close()
			return nil, fmt.Errorf("store: replay record %d (%s): %w", i, e.Type, err)
		}
	}
	return s, nil
}

// Append validates, persists, and then applies the events as one batch.
// If any event is invalid, nothing is written and nothing changes.
// If the WAL write fails, in-memory state is untouched.
func (s *Store) Append(events ...txn.Event) error {
	if len(events) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Step 1: validate against copies. working holds one copy per transaction
	// touched by the batch, so later events in the batch see earlier ones.
	working := make(map[string]*txn.Transaction)
	payloads := make([][]byte, 0, len(events))

	for i, e := range events {
		w, ok := working[e.TxnID]
		if !ok {
			if cur, exists := s.txns[e.TxnID]; exists {
				w = clone(cur)
			} else {
				w = &txn.Transaction{}
			}
			working[e.TxnID] = w
		}
		if err := w.Apply(e); err != nil {
			return fmt.Errorf("store: event %d (%s): %w", i, e.Type, err)
		}
		b, err := e.Marshal()
		if err != nil {
			return fmt.Errorf("store: event %d: encode: %w", i, err)
		}
		payloads = append(payloads, b)
	}

	// Step 2: persist. Once this returns nil, the decision survives a crash.
	if err := s.log.AppendBatch(payloads); err != nil {
		return err
	}

	// Step 3: commit. The working copies already contain the applied events,
	// so we swap them in instead of applying a second time.
	for id, w := range working {
		s.txns[id] = w
	}
	return nil
}

// Get returns a snapshot of one transaction. The caller can change the
// snapshot freely without affecting the store.
func (s *Store) Get(id string) (*txn.Transaction, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.txns[id]
	if !ok {
		return nil, false
	}
	return clone(t), true
}

// List returns snapshots of every transaction, oldest first.
func (s *Store) List() []*txn.Transaction {
	return s.collect(func(*txn.Transaction) bool { return true })
}

// Active returns snapshots of transactions that are not finished. Recovery
// walks this list after a restart.
func (s *Store) Active() []*txn.Transaction {
	return s.collect(func(t *txn.Transaction) bool { return !t.State.Terminal() })
}

func (s *Store) collect(keep func(*txn.Transaction) bool) []*txn.Transaction {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]*txn.Transaction, 0, len(s.txns))
	for _, t := range s.txns {
		if keep(t) {
			out = append(out, clone(t))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Close closes the underlying log.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.log.Close()
}

// clone copies a transaction deeply enough that changing the copy's states,
// attempts, or error strings never touches the original. Payload slices are
// shared, which is safe because nothing in the system mutates them.
func clone(t *txn.Transaction) *txn.Transaction {
	c := *t
	c.Steps = make([]txn.Step, len(t.Steps))
	copy(c.Steps, t.Steps)
	return &c
}
