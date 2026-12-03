package detector

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Status is the detector's current opinion of one participant.
type Status int

const (
	Unknown Status = iota // not being watched at all
	Alive
	Suspect
	Dead
)

func (s Status) String() string {
	switch s {
	case Alive:
		return "ALIVE"
	case Suspect:
		return "SUSPECT"
	case Dead:
		return "DEAD"
	default:
		return "UNKNOWN"
	}
}

var ErrNotWatched = errors.New("detector: participant is not being watched")

// Clock lets tests control time. Production uses SystemClock.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// SystemClock returns a Clock backed by the real clock. time.Now carries a
// monotonic reading, so measuring silence with it is immune to wall-clock
// adjustments (NTP steps, manual changes).
func SystemClock() Clock { return systemClock{} }

// Change describes one status transition.
type Change struct {
	ID   string
	From Status
	To   Status
	At   time.Time
}

// Config sets the thresholds. SuspectAfter should be several heartbeat
// intervals, so one lost heartbeat does not raise suspicion. DeadAfter should
// be much larger. Short thresholds detect crashes quickly but raise false
// alarms on slow networks; long ones are calmer but slower. There is no
// perfect setting, because a slow participant and a dead one look identical.
type Config struct {
	SuspectAfter time.Duration
	DeadAfter    time.Duration
	Clock        Clock

	// OnChange, if set, is called once for every status transition. It runs
	// on the goroutine that noticed the change, after the detector's lock is
	// released, so it may call back into the detector. It must not block for
	// long, and calls from different goroutines can interleave.
	OnChange func(Change)
}

func (c Config) validate() error {
	if c.SuspectAfter <= 0 {
		return errors.New("detector: SuspectAfter must be positive")
	}
	if c.DeadAfter <= c.SuspectAfter {
		return fmt.Errorf("detector: DeadAfter (%v) must be greater than SuspectAfter (%v)",
			c.DeadAfter, c.SuspectAfter)
	}
	return nil
}

// classify turns a length of silence into a status.
func (c Config) classify(silence time.Duration) Status {
	switch {
	case silence >= c.DeadAfter:
		return Dead
	case silence >= c.SuspectAfter:
		return Suspect
	default:
		return Alive
	}
}

type node struct {
	lastSeen time.Time
	status   Status // last status we reported, so we only report changes
}

// Detector tracks the last time each watched participant was heard from.
// All timestamps come from the detector's own clock, never from the
// participant, because a participant's clock can be wrong.
type Detector struct {
	mu    sync.Mutex
	cfg   Config
	nodes map[string]*node
}

func New(cfg Config) (*Detector, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = SystemClock()
	}
	return &Detector{cfg: cfg, nodes: make(map[string]*node)}, nil
}

// Watch starts tracking a participant. It starts out Alive with a fresh
// silence clock, which gives it a grace period of SuspectAfter to be heard
// from. Watching an id that is already watched changes nothing.
func (d *Detector) Watch(id string) error {
	if id == "" {
		return errors.New("detector: empty id")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.nodes[id]; ok {
		return nil
	}
	d.nodes[id] = &node{lastSeen: d.cfg.Clock.Now(), status: Alive}
	return nil
}

// Unwatch stops tracking a participant.
func (d *Detector) Unwatch(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.nodes, id)
}

// Heartbeat records that the participant was just heard from. A Dead or
// Suspect participant that speaks is Alive again: Dead is a guess, and
// guesses get corrected. Heartbeats for unwatched ids are rejected so a stray
// sender cannot add entries.
func (d *Detector) Heartbeat(id string) error {
	d.mu.Lock()
	n, ok := d.nodes[id]
	if !ok {
		d.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrNotWatched, id)
	}
	now := d.cfg.Clock.Now()

	// First catch up on the silence that preceded this heartbeat. If nobody
	// checked for a while, the participant may have been Dead and nobody
	// reported it; the history should show that before it comes back.
	var changes []Change
	if c, moved := d.refreshLocked(id, n, now); moved {
		changes = append(changes, c)
	}
	n.lastSeen = now
	if c, moved := d.refreshLocked(id, n, now); moved {
		changes = append(changes, c)
	}
	d.mu.Unlock()

	d.notify(changes)
	return nil
}

// Status returns the current status, or Unknown if the id is not watched.
func (d *Detector) Status(id string) Status {
	d.mu.Lock()
	n, ok := d.nodes[id]
	if !ok {
		d.mu.Unlock()
		return Unknown
	}
	var changes []Change
	if c, moved := d.refreshLocked(id, n, d.cfg.Clock.Now()); moved {
		changes = append(changes, c)
	}
	status := n.status
	d.mu.Unlock()

	d.notify(changes)
	return status
}

// Silence reports how long it has been since the participant was heard from.
func (d *Detector) Silence(id string) (time.Duration, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n, ok := d.nodes[id]
	if !ok {
		return 0, false
	}
	return d.cfg.Clock.Now().Sub(n.lastSeen), true
}

// IDs returns the watched participants in sorted order.
func (d *Detector) IDs() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.idsLocked()
}

// Evaluate re-checks every participant against the clock and returns the
// transitions it found. A transition is only ever reported once. A
// participant can move straight from Alive to Dead if nobody checked while it
// was Suspect.
func (d *Detector) Evaluate() []Change {
	changes, _ := d.evaluateAll()
	d.notify(changes)
	return changes
}

// Snapshot returns the current status of every watched participant.
func (d *Detector) Snapshot() map[string]Status {
	changes, snap := d.evaluateAll()
	d.notify(changes)
	return snap
}

func (d *Detector) evaluateAll() ([]Change, map[string]Status) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.cfg.Clock.Now()
	var changes []Change
	snap := make(map[string]Status, len(d.nodes))
	for _, id := range d.idsLocked() {
		n := d.nodes[id]
		if c, moved := d.refreshLocked(id, n, now); moved {
			changes = append(changes, c)
		}
		snap[id] = n.status
	}
	return changes, snap
}

// refreshLocked recomputes one node's status. Caller holds d.mu.
func (d *Detector) refreshLocked(id string, n *node, now time.Time) (Change, bool) {
	next := d.cfg.classify(now.Sub(n.lastSeen))
	if next == n.status {
		return Change{}, false
	}
	c := Change{ID: id, From: n.status, To: next, At: now}
	n.status = next
	return c, true
}

func (d *Detector) idsLocked() []string {
	ids := make([]string, 0, len(d.nodes))
	for id := range d.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (d *Detector) notify(changes []Change) {
	if d.cfg.OnChange == nil {
		return
	}
	for _, c := range changes {
		d.cfg.OnChange(c)
	}
}
