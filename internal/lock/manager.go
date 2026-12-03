package lock

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrLocked  = errors.New("lock: key is held by another owner")
	ErrNotHeld = errors.New("lock: lease is not held (it expired and was lost, or was never granted)")
	ErrExpired = errors.New("lock: lease expired")
)

// Clock lets tests control time. Production uses SystemClock.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// SystemClock returns a Clock backed by the real wall clock.
func SystemClock() Clock { return systemClock{} }

// Lease is what a successful Acquire hands back. The holder presents Token to
// participants so they can fence out stale holders.
type Lease struct {
	Owner     string
	Keys      []string // sorted, de-duplicated
	Token     uint64
	ExpiresAt time.Time
}

type entry struct {
	owner   string
	token   uint64
	expires time.Time
}

// Manager grants leases on named resources. It is in-memory: if the
// coordinator restarts, all locks are gone, which is safe because a recovering
// coordinator re-acquires what it needs before acting. Tokens must never go
// backwards across a restart; see NewManager.
type Manager struct {
	mu    sync.Mutex
	clock Clock
	next  uint64 // last token handed out
	held  map[string]entry
}

// NewManager creates a manager. The first token issued will be floor+1, so
// pass a floor at least as large as any token issued before a restart. A
// simple choice is the current Unix time in nanoseconds: far more than the
// number of grants a process can make between restarts. That relies on the
// clock not jumping backwards by a large amount; a production system would
// persist a high-water mark instead.
func NewManager(clock Clock, floor uint64) *Manager {
	if clock == nil {
		clock = SystemClock()
	}
	return &Manager{clock: clock, next: floor, held: make(map[string]entry)}
}

// Acquire takes every key or none of them. It never blocks: if any key is
// held by a live lease, it returns ErrLocked and the caller decides when to
// retry. All keys are checked and granted under one mutex acquisition, which
// is what rules out deadlock: nobody ever holds some keys while waiting for
// others.
func (m *Manager) Acquire(owner string, keys []string, ttl time.Duration) (Lease, error) {
	if owner == "" {
		return Lease{}, errors.New("lock: owner is required")
	}
	if ttl <= 0 {
		return Lease{}, errors.New("lock: ttl must be positive")
	}
	norm, err := normalize(keys)
	if err != nil {
		return Lease{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock.Now()
	for _, k := range norm {
		if e, ok := m.held[k]; ok && now.Before(e.expires) {
			return Lease{}, fmt.Errorf("%w: %q is held by %q", ErrLocked, k, e.owner)
		}
	}

	m.next++
	expires := now.Add(ttl)
	for _, k := range norm {
		m.held[k] = entry{owner: owner, token: m.next, expires: expires}
	}
	return Lease{Owner: owner, Keys: norm, Token: m.next, ExpiresAt: expires}, nil
}

// Renew extends a lease that is still live. The token stays the same, because
// it identifies the grant, not the deadline. If the lease already expired, we
// refuse even if nobody else took the key: once a holder's lease has lapsed it
// must stop assuming it has exclusive access and start over with Acquire.
func (m *Manager) Renew(l Lease, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		return Lease{}, errors.New("lock: ttl must be positive")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock.Now()
	if err := m.check(l, now); err != nil {
		return Lease{}, err
	}
	expires := now.Add(ttl)
	for _, k := range l.Keys {
		e := m.held[k]
		e.expires = expires
		m.held[k] = e
	}
	l.ExpiresAt = expires
	return l, nil
}

// Release frees every key the lease still owns. It only removes entries that
// carry this lease's token, so a stale holder can never free a lock that was
// since granted to someone else. It returns ErrNotHeld if any key was no
// longer ours, after releasing the ones that were.
func (m *Manager) Release(l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	lost := false
	for _, k := range l.Keys {
		e, ok := m.held[k]
		if ok && e.owner == l.Owner && e.token == l.Token {
			delete(m.held, k)
		} else {
			lost = true
		}
	}
	if lost {
		return ErrNotHeld
	}
	return nil
}

// Valid reports whether the lease is live right now. Treat the answer as a
// hint, never as a guarantee: the lease can expire the instant after this
// returns. The real protection is the fencing check on the participant.
func (m *Manager) Valid(l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.check(l, m.clock.Now())
}

// Holder reports who holds key under a live lease.
func (m *Manager) Holder(key string) (owner string, token uint64, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, found := m.held[key]
	if !found || !m.clock.Now().Before(e.expires) {
		return "", 0, false
	}
	return e.owner, e.token, true
}

// Sweep deletes expired entries so the map does not grow forever, and returns
// how many it removed. Expired entries are already treated as free by
// Acquire, so this is only memory hygiene.
func (m *Manager) Sweep() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock.Now()
	n := 0
	for k, e := range m.held {
		if !now.Before(e.expires) {
			delete(m.held, k)
			n++
		}
	}
	return n
}

// check verifies the manager's own records, never the caller's copy of the
// lease, so a forged ExpiresAt or Keys list gains nothing. Caller holds m.mu.
func (m *Manager) check(l Lease, now time.Time) error {
	if len(l.Keys) == 0 {
		return ErrNotHeld
	}
	for _, k := range l.Keys {
		e, ok := m.held[k]
		if !ok || e.owner != l.Owner || e.token != l.Token {
			return fmt.Errorf("%w: %q", ErrNotHeld, k)
		}
		if !now.Before(e.expires) {
			return fmt.Errorf("%w: %q", ErrExpired, k)
		}
	}
	return nil
}

// normalize sorts and de-duplicates keys and rejects empty ones.
func normalize(keys []string) ([]string, error) {
	if len(keys) == 0 {
		return nil, errors.New("lock: at least one key is required")
	}
	seen := make(map[string]bool, len(keys))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == "" {
			return nil, errors.New("lock: empty key")
		}
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out, nil
}
