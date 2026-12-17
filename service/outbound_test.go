package service_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"hegel.dev/go/hegel"
	"maragu.dev/glue/oteltest"
	"maragu.dev/is"

	"app/model"
	"app/s4ql"
	"app/s4qltest"
	"app/service"
	"app/servicetest"
)

// newTarget for outbound checks, which answers with the given handler, and counts the requests it gets.
func newTarget(t *testing.T, h http.HandlerFunc) (*httptest.Server, *atomic.Int64) {
	t.Helper()

	var requests atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		h(w, r)
	}))
	t.Cleanup(s.Close)
	return s, &requests
}

func status(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
	}
}

// getAlerts unsent in the env's database.
func getAlerts(t *testing.T, e *servicetest.Env) []model.Alert {
	t.Helper()

	alerts, err := e.DB.GetAlerts(t.Context())
	is.NotError(t, err)
	return alerts
}

// getAlertID of the one unsent alert in the env's database.
func getAlertID(t *testing.T, e *servicetest.Env) model.ID {
	t.Helper()

	alerts := getAlerts(t, e)
	if len(alerts) != 1 {
		t.Fatal("expected 1 unsent alert, but got", len(alerts))
	}
	return alerts[0].ID
}

// tick the monitor of the env once, and advance its clock a minute after that.
func tick(t *testing.T, e *servicetest.Env) {
	t.Helper()

	is.NotError(t, e.Monitor.Tick(t.Context()))
	e.Clock.Advance(time.Minute)
}

func getCheck(t *testing.T, e *servicetest.Env, id model.ID) model.Check {
	t.Helper()

	for _, c := range e.Monitor.GetChecks() {
		if c.ID == id {
			return c
		}
	}
	t.Fatal("no check with ID", id)
	return model.Check{}
}

func TestMonitor_Tick_outbound(t *testing.T) {
	t.Parallel()

	t.Run("calls a target that answers 200 once per tick, without emails or writes", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, requests := newTarget(t, status(http.StatusOK))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		for range 5 {
			tick(t, e)
		}

		is.Equal(t, int64(5), requests.Load())
		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("marks a target that answers 500 down after 3 attempts, sending one email, and nothing more on later ticks", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, requests := newTarget(t, status(http.StatusInternalServerError))
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		down := e.Clock.Now()
		tick(t, e)

		is.Equal(t, int64(3), requests.Load())
		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, "uptime@example.com", emails[0].From)
		is.EqualSlice(t, []string{"me@example.com"}, emails[0].To)
		is.True(t, strings.Contains(emails[0].Text, "is down, since 2026-12-16 12:00:00 UTC"), emails[0].Text)

		// One commit saves the change with its alert, and one deletes the alert once it's sent.
		is.Equal(t, commits+2, s4qltest.CountCommits(t, e.DB))

		c = getCheck(t, e, c.ID)
		is.Equal(t, model.StatusDown, c.Status)
		is.True(t, down.Equal(c.Since))

		for range 5 {
			tick(t, e)
		}

		is.Equal(t, int64(18), requests.Load())
		is.Equal(t, 1, len(e.Lettermint.Emails()))
		is.Equal(t, commits+2, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("pauses between attempts with exponential backoff and jitter", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)

		sleeps := e.Clock.Sleeps()
		is.Equal(t, 2, len(sleeps))
		is.True(t, sleeps[0] >= 500*time.Millisecond && sleeps[0] <= time.Second, sleeps[0].String())
		is.True(t, sleeps[1] >= time.Second && sleeps[1] <= 2*time.Second, sleeps[1].String())
	})

	t.Run("keeps a target that fails twice and then answers 200 up, without emails or writes", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		var calls atomic.Int64
		target, requests := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) <= 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		tick(t, e)

		is.Equal(t, int64(3), requests.Load())
		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("sends exactly one email when a down target recovers", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		is.Equal(t, 1, len(e.Lettermint.Emails()))

		healthy.Store(true)
		up := e.Clock.Now()
		for range 3 {
			tick(t, e)
		}

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Up: "+target.URL, emails[1].Subject)
		is.True(t, strings.Contains(emails[1].Text, "is up again"), emails[1].Text)

		c = getCheck(t, e, c.ID)
		is.Equal(t, model.StatusUp, c.Status)
		is.True(t, up.Equal(c.Since))
	})

	t.Run("counts an attempt that hangs past the timeout as failed", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		hung := make(chan struct{})
		target, requests := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			hung <- struct{}{}
			<-r.Context().Done()
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		errs := make(chan error)
		go func() {
			errs <- e.Monitor.Tick(t.Context())
		}()

		// Each attempt is cut off only once the clock reaches its timeout.
		for range 3 {
			<-hung
			e.Clock.Advance(10 * time.Second)
		}
		is.NotError(t, <-errs)

		is.Equal(t, int64(3), requests.Load())
		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("counts an attempt whose body hangs past the timeout as failed, also after a lot of it", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		hung := make(chan struct{})
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(make([]byte, 2<<20))
			w.(http.Flusher).Flush()
			hung <- struct{}{}
			<-r.Context().Done()
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		errs := make(chan error)
		go func() {
			errs <- e.Monitor.Tick(t.Context())
		}()

		for range 3 {
			<-hung
			e.Clock.Advance(10 * time.Second)
		}
		is.NotError(t, <-errs)

		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
	})

	t.Run("follows a redirect to a target that answers 200, which is up", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		final, finalRequests := newTarget(t, status(http.StatusOK))
		redirect, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, final.URL, http.StatusFound)
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), redirect.URL)
		is.NotError(t, err)

		tick(t, e)

		is.Equal(t, int64(1), finalRequests.Load())
		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		is.Equal(t, 0, len(e.Lettermint.Emails()))
	})

	t.Run("counts a redirect to a target that answers 404 as failed", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		final, _ := newTarget(t, status(http.StatusNotFound))
		redirect, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, final.URL, http.StatusMovedPermanently)
		})
		c, err := e.Monitor.AddOutboundCheck(t.Context(), redirect.URL)
		is.NotError(t, err)

		tick(t, e)

		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
	})

	t.Run("counts a target that can't be reached as failed", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusOK))
		target.Close()
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)

		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("doesn't change a check when the tick is cancelled", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusOK))
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		is.NotError(t, e.Monitor.Tick(ctx))

		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})
}

func TestMonitor_Tick_alerts(t *testing.T) {
	t.Parallel()

	t.Run("sends no new email after a restart with a check that's already down", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		tick(t, e)
		is.Equal(t, 1, len(e.Lettermint.Emails()))
		commits := s4qltest.CountCommits(t, e.DB)

		e.Restart(t)
		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
		for range 3 {
			tick(t, e)
		}

		is.Equal(t, 1, len(e.Lettermint.Emails()))
		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("keeps an alert Lettermint fails to take, and sends it once Lettermint takes it, also after a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		is.Equal(t, 1, e.Lettermint.Attempts())

		// The alert is in the database, unsent
		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))

		tick(t, e)
		is.Equal(t, 2, e.Lettermint.Attempts())

		e.Restart(t)
		tick(t, e)
		is.Equal(t, 3, e.Lettermint.Attempts())
		alerts, err = e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		e.Lettermint.SetFailing(false)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, string(alerts[0].ID), emails[0].IdempotencyKey)

		alerts, err = e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(alerts))

		for range 3 {
			tick(t, e)
		}
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("sends alerts in the order the checks changed in, after Lettermint failed", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		healthy.Store(true)
		tick(t, e)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		e.Lettermint.SetFailing(false)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, "Up: "+target.URL, emails[1].Subject)
	})

	t.Run("drops an alert Lettermint will never accept, and sends the later ones", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetRejecting("Down: " + target.URL)

		tick(t, e)
		healthy.Store(true)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Up: "+target.URL, emails[0].Subject)

		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(alerts))
	})

	t.Run("sends an alert under a new idempotency key at once, when Lettermint got its key with another email", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := getAlertID(t, e)

		e.Lettermint.SetFailing(false)
		e.Lettermint.SetConflicting("invalid_idempotent_request", false)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, string(id)+"-1", emails[0].IdempotencyKey)
		is.EqualSlice(t, []string{string(id), string(id) + "-1"}, e.Lettermint.Keys())
		is.Equal(t, 0, len(getAlerts(t, e)))

		for range 3 {
			tick(t, e)
		}
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("sends an alert again under a new idempotency key, when Lettermint can't tell whether it sent it, also after a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailingAfterSending(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := getAlertID(t, e)
		is.Equal(t, 1, len(e.Lettermint.Emails()))

		// After the restart, the alert's own key is still blocked, so it's sent under the next one at once
		e.Lettermint.Reset()
		e.Restart(t)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails), "a duplicate, which is allowed")
		is.Equal(t, "Down: "+target.URL, emails[1].Subject)
		is.Equal(t, string(id)+"-1", emails[1].IdempotencyKey)
		is.Equal(t, 0, len(getAlerts(t, e)))

		for range 3 {
			tick(t, e)
		}
		is.Equal(t, 2, len(e.Lettermint.Emails()))
		is.Equal(t, 3, e.Lettermint.Attempts())
	})

	t.Run("keeps an alert's idempotency key while Lettermint is still processing it, and sends under it once it's done", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := getAlertID(t, e)

		e.Lettermint.SetFailing(false)
		e.Lettermint.SetConflicting("concurrent_idempotent_requests", false)
		tick(t, e)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		e.Lettermint.SetConflicting("", false)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, string(id), emails[0].IdempotencyKey)
		is.EqualSlice(t, []string{string(id)}, e.Lettermint.Keys())
	})

	t.Run("sends an alert under a new idempotency key, once Lettermint has said for a minute that it's still processing its key", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := getAlertID(t, e)

		e.Lettermint.SetFailing(false)
		e.Lettermint.SetConflicting("concurrent_idempotent_requests", false)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		e.Clock.Advance(time.Minute - time.Nanosecond)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.EqualSlice(t, []string{string(id)}, e.Lettermint.Keys())

		e.Clock.Advance(time.Nanosecond)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, string(id)+"-1", emails[0].IdempotencyKey)
		is.Equal(t, 0, len(getAlerts(t, e)))
	})

	t.Run("gives an idempotency key a new minute when Lettermint is processing it again, after another answer", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailing(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := string(getAlertID(t, e))

		e.Lettermint.SetFailing(false)
		e.Lettermint.SetConflicting("concurrent_idempotent_requests", false)
		tick(t, e)
		e.Lettermint.SetFailing(true)
		tick(t, e)
		e.Lettermint.SetFailing(false)
		tick(t, e)

		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.EqualSlice(t, []string{id}, e.Lettermint.Keys())
	})

	t.Run("gives each idempotency key a minute while Lettermint is still processing it", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailingWith(http.StatusConflict)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		// Lettermint has seen the alert's first 3 keys, and a restart starts again from the first
		tick(t, e)
		id := string(getAlertID(t, e))
		is.EqualSlice(t, []string{id, id + "-1", id + "-2"}, e.Lettermint.Keys())
		e.Restart(t)
		e.Lettermint.Reset()
		e.Lettermint.SetConflicting("concurrent_idempotent_requests", false)

		tick(t, e)
		is.Equal(t, 4, e.Lettermint.Attempts())

		// The first key has been busy for a minute, so the second is tried, which then gets a minute of its own
		tick(t, e)
		is.Equal(t, 6, e.Lettermint.Attempts())
		tick(t, e)
		is.Equal(t, 8, e.Lettermint.Attempts())
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		// The fourth key is one Lettermint hasn't seen
		tick(t, e)
		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, id+"-3", emails[0].IdempotencyKey)
	})

	t.Run("waits a minute before a new idempotency key while Lettermint keeps failing after sending, and twice as long for each key after that", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailingAfterSending(true)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		start := e.Clock.Now()
		tickAt := func(d time.Duration) {
			t.Helper()
			e.Clock.Advance(start.Add(d).Sub(e.Clock.Now()))
			is.NotError(t, e.Monitor.Tick(t.Context()))
		}

		tickAt(0)
		id := string(getAlertID(t, e))
		tickAt(time.Minute - time.Nanosecond)
		is.Equal(t, 1, len(e.Lettermint.Emails()))

		tickAt(time.Minute)
		is.Equal(t, 2, len(e.Lettermint.Emails()))

		tickAt(3*time.Minute - time.Nanosecond)
		is.Equal(t, 2, len(e.Lettermint.Emails()))

		tickAt(3 * time.Minute)
		tickAt(7*time.Minute - time.Nanosecond)
		is.Equal(t, 3, len(e.Lettermint.Emails()))

		tickAt(7 * time.Minute)
		emails := e.Lettermint.Emails()
		is.Equal(t, 4, len(emails))
		is.EqualSlice(t, []string{id, id + "-1", id + "-2", id + "-3"}, e.Lettermint.Keys())
	})

	t.Run("sends the later alerts of a check in order, once an alert's idempotency key is blocked", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailingAfterSending(true)
		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		down := getAlertID(t, e)

		e.Lettermint.Reset()
		healthy.Store(true)
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 3, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, string(down), emails[0].IdempotencyKey)
		is.Equal(t, "Down: "+target.URL, emails[1].Subject)
		is.Equal(t, string(down)+"-1", emails[1].IdempotencyKey)
		is.Equal(t, "Up: "+target.URL, emails[2].Subject)
		is.True(t, !strings.HasPrefix(emails[2].IdempotencyKey, string(down)), "the up alert has a key of its own")
		is.Equal(t, 0, len(getAlerts(t, e)))
	})

	t.Run("tries at most 3 idempotency keys for an alert per delivery, while Lettermint answers 409 to every one", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		e.Lettermint.SetFailingWith(http.StatusConflict)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		id := string(getAlertID(t, e))
		is.Equal(t, 3, e.Lettermint.Attempts())
		is.EqualSlice(t, []string{id, id + "-1", id + "-2"}, e.Lettermint.Keys())

		tick(t, e)
		is.Equal(t, 6, e.Lettermint.Attempts())

		e.Lettermint.Reset()
		tick(t, e)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, id+"-6", emails[0].IdempotencyKey)
		is.Equal(t, 7, e.Lettermint.Attempts())
	})

	t.Run("keeps changes it fails to save, and saves and sends them in order once it can", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		db := &failingDB{Database: e.DB}
		db.failing.Store(true)
		m := service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                db,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            servicetest.NewSender(t, e.Lettermint),
		})
		is.NotError(t, m.Prepare(t.Context()))

		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		c, err := m.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)
		healthy.Store(true)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		db.failing.Store(false)
		is.NotError(t, m.Tick(t.Context()))

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, "Up: "+target.URL, emails[1].Subject)

		checks, err := e.DB.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, c.ID, checks[0].ID)
		is.Equal(t, model.StatusUp, checks[0].Status)
	})

	t.Run("sends alerts it saved before, while a later change fails to save", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		db := &failingDB{Database: e.DB}
		m := service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                db,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            servicetest.NewSender(t, e.Lettermint),
		})
		is.NotError(t, m.Prepare(t.Context()))

		first, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := m.AddOutboundCheck(t.Context(), first.URL)
		is.NotError(t, err)

		// The first check's alert is saved, but Lettermint fails to take it
		e.Lettermint.SetFailing(true)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		// The second check's change can't be saved
		db.failing.Store(true)
		second, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err = m.AddOutboundCheck(t.Context(), second.URL)
		is.NotError(t, err)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)

		// Once Lettermint takes alerts again, the first alert goes out, though the second change still can't be saved
		e.Lettermint.SetFailing(false)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: "+first.URL, emails[0].Subject)

		db.failing.Store(false)
		is.NotError(t, m.Tick(t.Context()))
		emails = e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Down: "+second.URL, emails[1].Subject)
	})

	t.Run("sends later alerts while a sent alert can't be deleted, and doesn't send that one again", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		db := &failingDB{Database: e.DB}
		db.deletesFail.Store(true)
		m := service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                db,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            servicetest.NewSender(t, e.Lettermint),
		})
		is.NotError(t, m.Prepare(t.Context()))

		first, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := m.AddOutboundCheck(t.Context(), first.URL)
		is.NotError(t, err)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)

		second, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err = m.AddOutboundCheck(t.Context(), second.URL)
		is.NotError(t, err)
		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Down: "+first.URL, emails[0].Subject)
		is.Equal(t, "Down: "+second.URL, emails[1].Subject)

		db.deletesFail.Store(false)
		is.NotError(t, m.Tick(t.Context()))
		is.Equal(t, 2, len(e.Lettermint.Emails()))
		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(alerts))
	})

	t.Run("sends an alert that was saved when saving seemed to fail, also if its check is removed before saving it again", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		db := &failingDB{Database: e.DB}
		db.unknown.Store(true)
		m := service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                db,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            servicetest.NewSender(t, e.Lettermint),
		})
		is.NotError(t, m.Prepare(t.Context()))

		target, _ := newTarget(t, status(http.StatusInternalServerError))
		c, err := m.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		is.NotError(t, m.Tick(t.Context()))
		e.Clock.Advance(time.Minute)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		db.unknown.Store(false)
		is.NotError(t, m.RemoveCheck(t.Context(), c.ID))
		is.NotError(t, m.Tick(t.Context()))

		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)

		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(alerts))
	})

	t.Run("saves a change recorded while another alert fails to send, without waiting for the next tick", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		sender := &blockingSender{
			alertSender: servicetest.NewSender(t, e.Lettermint),
			entered:     make(chan struct{}),
			release:     make(chan struct{}),
		}
		m := service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                e.DB,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            sender,
		})
		is.NotError(t, m.Prepare(t.Context()))

		inbound, err := m.AddInboundCheck(t.Context(), "Backup", time.Minute)
		is.NotError(t, err)
		e.Clock.Advance(2 * time.Minute)
		is.NotError(t, m.Tick(t.Context()))
		is.Equal(t, 1, len(e.Lettermint.Emails()))

		target, _ := newTarget(t, status(http.StatusInternalServerError))
		outbound, err := m.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		// The tick saves the outbound check's change and blocks sending its alert, while the inbound check is
		// called, which records its change to up. Then the send fails.
		sender.armed.Store(true)
		ticked := make(chan error)
		go func() {
			ticked <- m.Tick(t.Context())
		}()
		select {
		case <-sender.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("tick never sent the outbound check's alert")
		}
		is.NotError(t, m.ReceiveInbound(t.Context(), inbound.ID))
		close(sender.release)
		is.NotError(t, <-ticked)

		checks, err := e.DB.GetChecks(t.Context())
		is.NotError(t, err)
		for _, c := range checks {
			switch c.ID {
			case inbound.ID:
				is.Equal(t, model.StatusUp, c.Status, "inbound check status in the database")
			case outbound.ID:
				is.Equal(t, model.StatusDown, c.Status, "outbound check status in the database")
			}
		}

		// Nothing more is sent after the failed send, until the next tick sends both alerts in order
		is.Equal(t, 1, e.Lettermint.Attempts())
		e.Clock.Advance(time.Minute)
		is.NotError(t, m.Tick(t.Context()))
		emails := e.Lettermint.Emails()
		is.Equal(t, 3, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[1].Subject)
		is.Equal(t, "Up: Backup", emails[2].Subject)
	})
}

// blockingSender of alerts which, once armed, blocks its first send until released, and then fails it.
// Later sends go through.
type blockingSender struct {
	alertSender interface {
		SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error
	}
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (s *blockingSender) SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error {
	if s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		<-s.release
		return errors.New("oh no")
	}
	return s.alertSender.SendAlert(ctx, a, idempotencyKey)
}

func TestMonitor_Tick_deadMansSwitch(t *testing.T) {
	t.Parallel()

	t.Run("calls the dead man's switch with a GET once per tick", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		for range 3 {
			tick(t, e)
		}

		is.EqualSlice(t, []string{http.MethodGet, http.MethodGet, http.MethodGet}, e.DeadMansSwitch.Requests())
	})

	t.Run("stops calling the dead man's switch once an alert has waited more than 5 minutes to be sent, until it's sent", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailingWith(http.StatusUnauthorized)

		// The down alert is created in the first tick, and has waited 5 minutes at the sixth
		for range 6 {
			tick(t, e)
		}
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		// At the seventh, it has waited more than 5 minutes
		tick(t, e)
		tick(t, e)
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))

		// Once the alert is sent, the dead man's switch is called again from the next tick on
		e.Lettermint.SetFailingWith(0)
		tick(t, e)
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))
		is.Equal(t, 1, len(e.Lettermint.Emails()))
		tick(t, e)
		is.Equal(t, 7, len(e.DeadMansSwitch.Requests()))
	})

	t.Run("keeps calling the dead man's switch while no alert has waited more than 5 minutes to be sent", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailing(true)

		tick(t, e)
		e.Clock.Advance(4 * time.Minute)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, 2, len(e.DeadMansSwitch.Requests()))

		e.Lettermint.SetFailing(false)
		tick(t, e)
		tick(t, e)
		is.Equal(t, 4, len(e.DeadMansSwitch.Requests()))
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("stops calling the dead man's switch once a change has waited more than 5 minutes to be saved", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		db := &failingDB{Database: e.DB}
		db.failing.Store(true)
		e.Monitor = service.NewMonitor(service.NewMonitorOptions{
			Clock:             e.Clock,
			DB:                db,
			DeadMansSwitchURL: e.DeadMansSwitch.URL,
			Log:               servicetest.NewLogger(t),
			Sender:            servicetest.NewSender(t, e.Lettermint),
		})
		is.NotError(t, e.Monitor.Prepare(t.Context()))
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		for range 7 {
			tick(t, e)
		}
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))

		db.failing.Store(false)
		tick(t, e)
		tick(t, e)
		is.Equal(t, 7, len(e.DeadMansSwitch.Requests()))
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("doesn't call the dead man's switch at the first tick after a restart that finds an alert unsent for more than 5 minutes", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailing(true)
		tick(t, e)
		is.Equal(t, 1, len(e.DeadMansSwitch.Requests()))

		// The instance was gone for a while, and Lettermint works when the next one starts
		e.Clock.Advance(10 * time.Minute)
		e.Lettermint.SetFailing(false)
		e.Restart(t)

		tick(t, e)
		is.Equal(t, 1, len(e.DeadMansSwitch.Requests()))
		is.Equal(t, 1, len(e.Lettermint.Emails()))
		tick(t, e)
		is.Equal(t, 2, len(e.DeadMansSwitch.Requests()))
	})

	t.Run("counts a rejected alert as waiting until a restart, even if later alerts are sent", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		var healthy atomic.Bool
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			if !healthy.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		// The down alert is rejected and dropped in the first tick, and a later up alert is sent
		e.Lettermint.SetRejecting("Down: " + target.URL)
		tick(t, e)
		healthy.Store(true)
		tick(t, e)
		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Up: "+target.URL, emails[0].Subject)

		// The rejected alert has waited 5 minutes at the sixth tick, and more than that from the seventh
		for range 4 {
			tick(t, e)
		}
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))
		for range 3 {
			tick(t, e)
		}
		is.Equal(t, 6, len(e.DeadMansSwitch.Requests()))

		// A restart forgets it
		e.Restart(t)
		tick(t, e)
		is.Equal(t, 7, len(e.DeadMansSwitch.Requests()))
	})

}

// rootSpans named the given name.
func rootSpans(sr *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var spans []sdktrace.ReadOnlySpan
	for _, s := range sr.Ended() {
		if s.Name() == name && !s.Parent().IsValid() {
			spans = append(spans, s)
		}
	}
	return spans
}

// childSpansOf the given span, named the given name.
func childSpansOf(sr *tracetest.SpanRecorder, parent sdktrace.ReadOnlySpan, name string) []sdktrace.ReadOnlySpan {
	var spans []sdktrace.ReadOnlySpan
	for _, s := range sr.Ended() {
		if s.Name() == name && s.Parent().SpanID() == parent.SpanContext().SpanID() {
			spans = append(spans, s)
		}
	}
	return spans
}

// TestMonitor_Tick_outboundSpans doesn't run in parallel, since it records the spans of the global
// tracer provider.
func TestMonitor_Tick_outboundSpans(t *testing.T) {
	t.Run("records one root span per outbound check run, with its attempts as children", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		c, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		tick(t, e)
		tick(t, e)

		spans := rootSpans(sr, "uptime.outbound_check")
		is.Equal(t, 2, len(spans))

		for i, span := range spans {
			attrs := span.Attributes()
			is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.id", string(c.ID))))
			is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.name", target.URL)))
			is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.url", target.URL)))
			is.True(t, oteltest.HasAttribute(attrs, attribute.Int("uptime.check.attempts", 3)))
			is.True(t, oteltest.HasAttribute(attrs, attribute.Int("uptime.check.status_code", http.StatusInternalServerError)))
			is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.result", "down")))
			is.True(t, oteltest.HasAttribute(attrs, attribute.Bool("uptime.check.state_changed", i == 0)))

			is.Equal(t, 3, len(childSpansOf(sr, span, "GET")))
		}

		is.Equal(t, 1, len(childSpansOf(sr, spans[0], "lettermint.send")))
		is.Equal(t, 0, len(childSpansOf(sr, spans[1], "lettermint.send")))
	})
}

// TestMonitor_Tick_deadMansSwitchSpans doesn't run in parallel, since it records the spans of the global
// tracer provider.
func TestMonitor_Tick_deadMansSwitchSpans(t *testing.T) {
	t.Run("records one root span per tick, which is an error while the dead man's switch isn't called", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetRejecting("Down: " + target.URL)

		tick(t, e)
		e.Clock.Advance(5 * time.Minute)
		tick(t, e)
		e.Restart(t)
		tick(t, e)

		spans := rootSpans(sr, "uptime.dead_mans_switch")
		is.Equal(t, 3, len(spans))
		checkDeadMansSwitchSpans(t, sr, spans, []string{"", "alert rejected", ""})
	})

	t.Run("records why the dead man's switch isn't called while an alert has waited more than 5 minutes to be sent", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailing(true)

		tick(t, e)
		e.Clock.Advance(5 * time.Minute)
		tick(t, e)

		spans := rootSpans(sr, "uptime.dead_mans_switch")
		is.Equal(t, 2, len(spans))
		checkDeadMansSwitchSpans(t, sr, spans, []string{"", "alert waited more than 5 minutes"})
	})
}

// checkDeadMansSwitchSpans against why each call was paused, which is empty for a call that wasn't.
func checkDeadMansSwitchSpans(t *testing.T, sr *tracetest.SpanRecorder, spans []sdktrace.ReadOnlySpan, reasons []string) {
	t.Helper()

	for i, reason := range reasons {
		attrs := spans[i].Attributes()
		is.True(t, oteltest.HasAttribute(attrs, attribute.Bool("uptime.dead_mans_switch.paused", reason != "")), "span", i)
		if reason != "" {
			is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.dead_mans_switch.pause_reason", reason)), "span", i)
			is.Equal(t, codes.Error, spans[i].Status().Code)
			is.Equal(t, 0, len(childSpansOf(sr, spans[i], "GET")))
			continue
		}
		is.True(t, !oteltest.HasAttributeKey(attrs, "uptime.dead_mans_switch.pause_reason"), "span", i)
		is.Equal(t, codes.Unset, spans[i].Status().Code)
		is.Equal(t, 1, len(childSpansOf(sr, spans[i], "GET")))
	}
}

// failingDB fails to save transitions while failing is true, saves them but returns an error anyway while
// unknown is true, like s4ql when it can't tell whether a commit happened, and fails to delete alerts while
// deletesFail is true.
type failingDB struct {
	*s4ql.Database
	failing     atomic.Bool
	unknown     atomic.Bool
	deletesFail atomic.Bool
}

func (d *failingDB) DeleteAlert(ctx context.Context, id model.ID) error {
	if d.deletesFail.Load() {
		return errors.New("oh no, can't delete")
	}
	return d.Database.DeleteAlert(ctx, id)
}

func (d *failingDB) SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error {
	if d.failing.Load() {
		return errors.New("oh no")
	}
	if err := d.Database.SaveTransition(ctx, id, status, since, alert); err != nil {
		return err
	}
	if d.unknown.Load() {
		return errors.New("oh no, maybe")
	}
	return nil
}

func TestMonitor_Tick_outboundRetries(t *testing.T) {
	t.Parallel()

	t.Run("makes up to 3 attempts with backoff and jitter, within a minute, and is up if and only if one answers 2xx", func(t *testing.T) {
		t.Parallel()

		// Each attempt at /check answers as the script says: with a status code, with a 200 whose body is
		// cut short, or by redirecting to /ok or /fail.
		type attempt struct {
			statusCode int
			cut        bool
			redirectTo string
		}
		var mu sync.Mutex
		var script []attempt
		var attempts int
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ok":
				w.WriteHeader(http.StatusOK)
				return
			case "/fail":
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			mu.Lock()
			a := attempt{statusCode: http.StatusTeapot}
			if attempts < len(script) {
				a = script[attempts]
			}
			attempts++
			mu.Unlock()

			switch {
			case a.cut:
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("cut"))
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			case a.redirectTo != "":
				http.Redirect(w, r, a.redirectTo, http.StatusFound)
			default:
				w.WriteHeader(a.statusCode)
			}
		})
		deadMansSwitch := servicetest.NewCounter(t, http.StatusOK)
		lettermint := servicetest.NewLettermint(t)
		var pauses [2][]time.Duration

		hegel.Test(t, func(ht *hegel.T) {
			// Each case's monitor has its own HTTP client, so closing the connections it leaves keeps many
			// cases from using up the local ports.
			defer func() {
				target.CloseClientConnections()
				deadMansSwitch.CloseClientConnections()
				lettermint.CloseClientConnections()
			}()

			drawn := hegel.Draw(ht, hegel.Lists(hegel.OneOf(
				hegel.Map(hegel.Integers(200, 599), func(code int) attempt { return attempt{statusCode: code} }),
				hegel.Just(attempt{cut: true}),
				hegel.Map(hegel.SampledFrom([]string{"/ok", "/fail"}), func(to string) attempt { return attempt{redirectTo: to} }),
			)).MinSize(3).MaxSize(3))
			mu.Lock()
			script, attempts = drawn, 0
			mu.Unlock()

			clock := servicetest.NewClock()
			m := service.NewMonitor(service.NewMonitorOptions{
				Clock:             clock,
				DB:                newMemBackend(),
				DeadMansSwitchURL: deadMansSwitch.URL,
				Log:               slog.New(slog.DiscardHandler),
				Sender:            servicetest.NewSender(ht.T, lettermint),
			})
			is.NotError(ht, m.Prepare(ht.Context()))
			c, err := m.AddOutboundCheck(ht.Context(), target.URL+"/check")
			is.NotError(ht, err)

			// The fake clock only ends timeouts when advanced, so a real one keeps a hanging call from hanging
			// the test.
			ctx, cancel := context.WithTimeout(ht.Context(), 10*time.Second)
			defer cancel()
			is.NotError(ht, m.Tick(ctx))
			is.NotError(ht, ctx.Err(), "tick took too long")

			// The expected result, from the script alone.
			expectedAttempts, expectedStatus := 3, model.StatusDown
			for i, a := range drawn {
				if (a.statusCode >= 200 && a.statusCode <= 299) || a.redirectTo == "/ok" {
					expectedAttempts, expectedStatus = i+1, model.StatusUp
					break
				}
			}

			mu.Lock()
			got := attempts
			mu.Unlock()
			is.Equal(ht, expectedAttempts, got, "requests to the target")
			is.Equal(ht, expectedStatus, getCheckOf(ht, m, c.ID).Status)

			// Between attempts, it pauses half the backoff and a random part of the other half, and the backoff
			// starts at a second and doubles.
			sleeps := clock.Sleeps()
			is.Equal(ht, expectedAttempts-1, len(sleeps), "pauses")
			var total time.Duration
			for i, d := range sleeps {
				backoff := time.Second << i
				is.True(ht, d >= backoff/2 && d <= backoff, "pause", i, "is", d)
				total += d
				pauses[i] = append(pauses[i], d)
			}

			// Every attempt, and the call of the dead man's switch, is bounded by 10 seconds, so the run is
			// done well within the minute.
			timeouts := clock.Timeouts()
			is.Equal(ht, expectedAttempts+1, len(timeouts), "timeouts")
			for _, d := range timeouts {
				is.Equal(ht, 10*time.Second, d)
			}
			is.True(ht, total+time.Duration(expectedAttempts)*10*time.Second < time.Minute, "run takes at most",
				total+time.Duration(expectedAttempts)*10*time.Second)
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 100)))

		// The jitter makes the pauses differ between runs, which takes a few of them to see.
		for i, ds := range pauses {
			if len(ds) >= 3 {
				is.True(t, slices.ContainsFunc(ds, func(d time.Duration) bool { return d != ds[0] }), "pause", i, "is always", ds[0])
			}
		}
	})
}

func getCheckOf(t *hegel.T, m *service.Monitor, id model.ID) model.Check {
	for _, c := range m.GetChecks() {
		if c.ID == id {
			return c
		}
	}
	t.Fatal("no check with ID", id)
	return model.Check{}
}
