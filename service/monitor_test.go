package service_test

import (
	"context"
	"testing"
	"time"

	"maragu.dev/is"

	"app/s4qltest"
	"app/servicetest"
)

func TestMonitor_Start(t *testing.T) {
	t.Parallel()

	t.Run("gets ready, ticks at once, and returns nil when the context is done", func(t *testing.T) {
		t.Parallel()

		clock := servicetest.NewClock()
		deadMansSwitch := servicetest.NewCounter(t, 200)
		m := servicetest.NewMonitor(t, s4qltest.NewDatabase(t), clock, servicetest.NewLettermint(t), deadMansSwitch.URL)
		is.True(t, !m.Ready())

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 1)
		go func() {
			errs <- m.Start(ctx)
		}()

		// Polls, since the first tick runs in the background. The bound is generous.
		deadline := time.Now().Add(10 * time.Second)
		for len(deadMansSwitch.Requests()) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("no tick within 10 seconds")
			}
			time.Sleep(time.Millisecond)
		}
		is.True(t, m.Ready())

		cancel()
		is.NotError(t, <-errs)
	})
}

func TestMonitor_Tick(t *testing.T) {
	t.Parallel()

	t.Run("returns an error and isn't ready anymore when the database doesn't serve, without calling the dead man's switch", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		is.True(t, e.Monitor.Ready())
		is.NotError(t, e.DB.Close())

		err := e.Monitor.Tick(t.Context())
		is.True(t, err != nil, "expected an error")
		is.True(t, !e.Monitor.Ready())
		is.Equal(t, 0, len(e.DeadMansSwitch.Requests()))
	})
}
