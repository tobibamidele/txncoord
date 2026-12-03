package lock

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrStaleToken = errors.New("fence: stale fencing token")
	ErrNoToken    = errors.New("fence: missing fencing token")
)

// Fence is the participant's side of fencing. For each resource it remembers
// the highest token it has accepted and rejects anything lower. Tokens are
// accepted if they are equal or higher, because one holder legitimately makes
// many requests under the same token.
type Fence struct {
	mu      sync.Mutex
	highest map[string]uint64
}

func NewFence() *Fence {
	return &Fence{highest: make(map[string]uint64)}
}

// Check validates a token against all keys atomically: either every key
// accepts it and all are updated, or none are touched.
func (f *Fence) Check(keys []string, token uint64) error {
	if token == 0 {
		return ErrNoToken // 0 is never issued
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, k := range keys {
		if h := f.highest[k]; token < h {
			return fmt.Errorf("%w: key %q has seen %d, got %d", ErrStaleToken, k, h, token)
		}
	}
	for _, k := range keys {
		if token > f.highest[k] {
			f.highest[k] = token
		}
	}
	return nil
}
