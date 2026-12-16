package service

import (
	"context"
	"time"
)

// Clock the [Monitor] tells time with, sleeps between attempts with, and bounds calls with.
type Clock interface {
	Now() time.Time

	// Sleep for the given duration, or until the context is done, returning its error then.
	Sleep(ctx context.Context, d time.Duration) error

	// WithTimeout gives a context which is done after the given duration, like [context.WithTimeout].
	WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc)
}

// systemClock is the [Clock] of the system.
type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now()
}

func (systemClock) Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (systemClock) WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}
