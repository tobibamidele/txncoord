package lock

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1700000000, 0).UTC()} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestMutualExclusion(t *testing.T) {
	m := NewManager(newClock(), 0)
	keys := []string{"inventory/sku-1"}

	l1, err := m.Acquire("txn-1", keys, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire("txn-2", keys, 10*time.Second); !errors.Is(err, ErrLocked) {
		t.Fatalf("err = %v, want ErrLocked", err)
	}
	if err := m.Release(l1); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire("txn-2", keys, 10*time.Second); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

func TestAcquireIsAllOrNothing(t *testing.T) {
	m := NewManager(newClock(), 0)

	if _, err := m.Acquire("txn-1", []string{"b"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire("txn-2", []string{"a", "b"}, time.Minute); !errors.Is(err, ErrLocked) {
		t.Fatalf("err = %v, want ErrLocked", err)
	}
	if _, _, held := m.Holder("a"); held {
		t.Fatal("a was left locked by a failed multi-key acquire")
	}
}

func TestKeysAreNormalized(t *testing.T) {
	m := NewManager(newClock(), 0)
	l, err := m.Acquire("txn-1", []string{"b", "a", "b"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Keys) != 2 || l.Keys[0] != "a" || l.Keys[1] != "b" {
		t.Fatalf("keys = %v, want [a b]", l.Keys)
	}
	if _, err := m.Acquire("txn-1", nil, time.Minute); err == nil {
		t.Fatal("empty key list should fail")
	}
	if _, err := m.Acquire("txn-1", []string{""}, time.Minute); err == nil {
		t.Fatal("empty key should fail")
	}
}

func TestExpiryAllowsTakeoverAndTokensIncrease(t *testing.T) {
	clk := newClock()
	m := NewManager(clk, 0)
	keys := []string{"k"}

	l1, err := m.Acquire("txn-1", keys, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(11 * time.Second)

	l2, err := m.Acquire("txn-2", keys, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if l2.Token <= l1.Token {
		t.Fatalf("token %d is not greater than %d", l2.Token, l1.Token)
	}

	// The old holder wakes up. It must not be able to renew or release.
	if _, err := m.Renew(l1, 10*time.Second); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("renew err = %v, want ErrNotHeld", err)
	}
	if err := m.Release(l1); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("release err = %v, want ErrNotHeld", err)
	}
	if owner, _, ok := m.Holder("k"); !ok || owner != "txn-2" {
		t.Fatalf("holder = %q, %v; txn-2 must still hold the lock", owner, ok)
	}
}

func TestRenewExtendsLease(t *testing.T) {
	clk := newClock()
	m := NewManager(clk, 0)

	l, err := m.Acquire("txn-1", []string{"k"}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	clk.Advance(6 * time.Second)
	l, err = m.Renew(l, 10*time.Second) // now expires at t+16s
	if err != nil {
		t.Fatal(err)
	}

	clk.Advance(6 * time.Second) // t+12s: would have expired without the renew
	if err := m.Valid(l); err != nil {
		t.Fatalf("valid: %v", err)
	}

	clk.Advance(5 * time.Second) // t+17s
	if _, err := m.Renew(l, 10*time.Second); !errors.Is(err, ErrExpired) {
		t.Fatalf("err = %v, want ErrExpired", err)
	}
}

func TestFloorAndSweep(t *testing.T) {
	clk := newClock()
	m := NewManager(clk, 100)

	l, err := m.Acquire("txn-1", []string{"k"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if l.Token != 101 {
		t.Fatalf("token = %d, want 101", l.Token)
	}

	clk.Advance(2 * time.Second)
	if n := m.Sweep(); n != 1 {
		t.Fatalf("swept %d, want 1", n)
	}
}

func TestOnlyOneConcurrentWinner(t *testing.T) {
	m := NewManager(SystemClock(), 0)

	var wins int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := m.Acquire(fmt.Sprintf("txn-%d", i), []string{"hot"}, time.Minute); err == nil {
				atomic.AddInt32(&wins, 1)
			}
		}(i)
	}
	wg.Wait()

	if wins != 1 {
		t.Fatalf("%d goroutines won the lock, want exactly 1", wins)
	}
}

func TestFenceRejectsStaleHolder(t *testing.T) {
	clk := newClock()
	m := NewManager(clk, 0)
	fence := NewFence()
	keys := []string{"account/42"}

	// A takes the lock, then stalls past its lease.
	a, err := m.Acquire("txn-A", keys, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(11 * time.Second)

	// B legitimately takes over and writes.
	b, err := m.Acquire("txn-B", keys, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := fence.Check(keys, b.Token); err != nil {
		t.Fatalf("B rejected: %v", err)
	}
	if err := fence.Check(keys, b.Token); err != nil {
		t.Fatalf("B's second request rejected: %v", err)
	}

	// A wakes up, still believing it holds the lock, and tries to write.
	if err := fence.Check(keys, a.Token); !errors.Is(err, ErrStaleToken) {
		t.Fatalf("err = %v, want ErrStaleToken", err)
	}
	if err := fence.Check(keys, 0); !errors.Is(err, ErrNoToken) {
		t.Fatalf("err = %v, want ErrNoToken", err)
	}
}
