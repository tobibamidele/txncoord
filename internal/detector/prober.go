package detector

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ProbeFunc checks one participant. It returns nil if the participant
// answered. It must stop promptly when ctx is cancelled, or the round that
// called it will hang.
type ProbeFunc func(ctx context.Context, id string) error

// Prober is the active half of failure detection: on a timer, it pings every
// watched participant and feeds the answers to the Detector.
type Prober struct {
	d        *Detector
	probe    ProbeFunc
	interval time.Duration
	timeout  time.Duration
}

// NewProber creates a prober. timeout bounds each individual probe and should
// be shorter than interval so rounds do not run into each other.
func NewProber(d *Detector, probe ProbeFunc, interval, timeout time.Duration) (*Prober, error) {
	if d == nil || probe == nil {
		return nil, errors.New("detector: prober needs a detector and a probe function")
	}
	if interval <= 0 || timeout <= 0 {
		return nil, errors.New("detector: interval and timeout must be positive")
	}
	return &Prober{d: d, probe: probe, interval: interval, timeout: timeout}, nil
}

// ProbeOnce runs one round: every watched participant is probed in parallel,
// so one slow participant cannot delay the checks on the others. A successful
// probe counts as a heartbeat. A failed or timed-out probe is not recorded
// at all. We only learn that the participant was silent, which is exactly
// what the clock already measures.
func (p *Prober) ProbeOnce(ctx context.Context) {
	var wg sync.WaitGroup
	for _, id := range p.d.IDs() {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, p.timeout)
			defer cancel()
			if err := p.probe(pctx, id); err == nil {
				// ErrNotWatched here just means it was unwatched mid-round.
				_ = p.d.Heartbeat(id)
			}
		}(id)
	}
	wg.Wait()
	p.d.Evaluate()
}

// Run probes immediately and then every interval until ctx is cancelled.
func (p *Prober) Run(ctx context.Context) {
	t := time.NewTicker(p.interval)
	defer t.Stop()

	p.ProbeOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.ProbeOnce(ctx)
		}
	}
}
