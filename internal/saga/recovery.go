package saga

import (
	"context"
	"errors"
	"fmt"
)

// Recover resumes every transaction that has not reached a terminal state.
//
// It is not a special correctness path: recovery is the normal Run loop
// resumed from the log. An IN_FLIGHT step becomes UNCERTAIN first, then the
// driver resolves it by inquiry or by a same-key retry.
//
// A transaction held by another live coordinator is skipped. An aborted
// transaction is not an error. A stuck one is reported.
func (c *Coordinator) Recover(ctx context.Context) error {
	var errs []error

	for _, t := range c.store.Active() {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := c.Run(ctx, t.ID)
		switch {
		case err == nil, errors.Is(err, ErrCompensated), errors.Is(err, ErrBusy):
			continue
		default:
			errs = append(errs, fmt.Errorf("saga: recover %s: %w", t.ID, err))
		}
	}

	return errors.Join(errs...)
}
