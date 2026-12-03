package detector

import (
	"context"
	"errors"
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

// recorder collects OnChange calls. It locks because the prober can report
// changes from several goroutines at once.
type recorder struct {
	mu      sync.Mutex
	changes []Change
}

func (r *recorder) record(c Change) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.changes = append(r.changes, c)
}

func (r *recorder) all() []Change {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Change(nil), r.changes...)
}

func newDetector(t *testing.T) (*Detector, *fakeClock, *recorder) {
	t.Helper()
	clk := newClock()
	rec := &recorder{}
	d, err := New(Config{
		SuspectAfter: 3 * time.Second,
		DeadAfter:    10 * time.Second,
		Clock:        clk,
		OnChange:     rec.record,
	})
	if err != nil {
		t.Fatal(err)
	}
	return d, clk, rec
}

func watch(t *testing.T, d *Detector, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := d.Watch(id); err != nil {
			t.Fatal(err)
		}
	}
}

func expectStatus(t *testing.T, d *Detector, id string, want Status) {
	t.Helper()
	if got := d.Status(id); got != want {
		t.Fatalf("%s status = %s, want %s", id, got, want)
	}
}

func TestAliveSuspectDeadAndRecovery(t *testing.T) {
	d, clk, rec := newDetector(t)
	watch(t, d, "p1")

	expectStatus(t, d, "p1", Alive)
	clk.Advance(2 * time.Second)
	expectStatus(t, d, "p1", Alive)
	clk.Advance(1 * time.Second) // 3s of silence
	expectStatus(t, d, "p1", Suspect)
	clk.Advance(6 * time.Second) // 9s
	expectStatus(t, d, "p1", Suspect)
	clk.Advance(1 * time.Second) // 10s
	expectStatus(t, d, "p1", Dead)

	if err := d.Heartbeat("p1"); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, d, "p1", Alive)

	want := []Status{Suspect, Dead, Alive}
	got := rec.all()
	if len(got) != len(want) {
		t.Fatalf("got %d changes, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].To != want[i] {
			t.Fatalf("change %d went to %s, want %s", i, got[i].To, want[i])
		}
	}
}

func TestHeartbeatResetsSilence(t *testing.T) {
	d, clk, _ := newDetector(t)
	watch(t, d, "p1")

	clk.Advance(2 * time.Second)
	if err := d.Heartbeat("p1"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Second) // 4s since start, but only 2s since the heartbeat
	expectStatus(t, d, "p1", Alive)

	silence, ok := d.Silence("p1")
	if !ok || silence != 2*time.Second {
		t.Fatalf("silence = %v, %v; want 2s, true", silence, ok)
	}
}

func TestHeartbeatAfterLongSilenceReportsBothTransitions(t *testing.T) {
	d, clk, rec := newDetector(t)
	watch(t, d, "p1")

	// Nobody evaluates during the silence, so the detector never saw Suspect.
	clk.Advance(20 * time.Second)
	if err := d.Heartbeat("p1"); err != nil {
		t.Fatal(err)
	}

	got := rec.all()
	if len(got) != 2 || got[0].To != Dead || got[1].To != Alive {
		t.Fatalf("changes = %+v, want ALIVE->DEAD then DEAD->ALIVE", got)
	}
}

func TestEvaluateReportsEachChangeOnce(t *testing.T) {
	d, clk, rec := newDetector(t)
	watch(t, d, "a", "b")

	clk.Advance(2 * time.Second)
	if err := d.Heartbeat("b"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Second)

	first := d.Evaluate()
	if len(first) != 1 || first[0].ID != "a" || first[0].To != Suspect {
		t.Fatalf("first evaluate = %+v, want only a -> SUSPECT", first)
	}
	if again := d.Evaluate(); len(again) != 0 {
		t.Fatalf("second evaluate = %+v, want nothing new", again)
	}
	if n := len(rec.all()); n != 1 {
		t.Fatalf("OnChange called %d times, want 1", n)
	}

	snap := d.Snapshot()
	if snap["a"] != Suspect || snap["b"] != Alive {
		t.Fatalf("snapshot = %v", snap)
	}
}

func TestUnwatchedParticipants(t *testing.T) {
	d, _, _ := newDetector(t)

	expectStatus(t, d, "ghost", Unknown)
	if err := d.Heartbeat("ghost"); !errors.Is(err, ErrNotWatched) {
		t.Fatalf("err = %v, want ErrNotWatched", err)
	}
	if err := d.Watch(""); err == nil {
		t.Fatal("empty id should be rejected")
	}

	watch(t, d, "p1")
	expectStatus(t, d, "p1", Alive)
	d.Unwatch("p1")
	expectStatus(t, d, "p1", Unknown)
}

func TestConfigValidation(t *testing.T) {
	bad := []Config{
		{SuspectAfter: 0, DeadAfter: time.Second},
		{SuspectAfter: time.Second, DeadAfter: time.Second},
		{SuspectAfter: 5 * time.Second, DeadAfter: time.Second},
	}
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Fatalf("config %d should have been rejected", i)
		}
	}
}

func TestProberMarksSilentNode(t *testing.T) {
	d, clk, _ := newDetector(t)
	watch(t, d, "a", "b")

	probe := func(ctx context.Context, id string) error {
		if id == "b" {
			return errors.New("connection refused")
		}
		return nil
	}
	p, err := NewProber(d, probe, time.Second, 500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	p.ProbeOnce(ctx)
	clk.Advance(4 * time.Second)
	p.ProbeOnce(ctx)
	expectStatus(t, d, "a", Alive)
	expectStatus(t, d, "b", Suspect)

	clk.Advance(7 * time.Second) // b has been silent for 11s
	p.ProbeOnce(ctx)
	expectStatus(t, d, "a", Alive)
	expectStatus(t, d, "b", Dead)
}

func TestProbeTimeoutIsNotASuccess(t *testing.T) {
	d, clk, _ := newDetector(t)
	watch(t, d, "slow")

	probe := func(ctx context.Context, id string) error {
		<-ctx.Done()
		return ctx.Err()
	}
	p, err := NewProber(d, probe, time.Second, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		p.ProbeOnce(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ProbeOnce did not honor the probe timeout")
	}

	clk.Advance(5 * time.Second)
	expectStatus(t, d, "slow", Suspect)
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	d, _, _ := newDetector(t)
	watch(t, d, "a")

	var calls int32
	probe := func(ctx context.Context, id string) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}
	p, err := NewProber(d, probe, 10*time.Millisecond, 5*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
	if atomic.LoadInt32(&calls) == 0 {
		t.Fatal("Run never probed")
	}
}

func TestConcurrentUse(t *testing.T) {
	d, clk, _ := newDetector(t)
	ids := []string{"a", "b", "c"}
	watch(t, d, ids...)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := ids[i%len(ids)]
			for j := 0; j < 100; j++ {
				_ = d.Heartbeat(id)
				_ = d.Status(id)
				_ = d.Snapshot()
				if j%10 == 0 {
					clk.Advance(time.Second)
				}
			}
		}(i)
	}
	wg.Wait()
}
