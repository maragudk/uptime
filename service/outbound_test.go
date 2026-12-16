package service_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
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

// failingDB fails to save transitions while failing is true.
type failingDB struct {
	*s4ql.Database
	failing atomic.Bool
}

func (d *failingDB) SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error {
	if d.failing.Load() {
		return errors.New("oh no")
	}
	return d.Database.SaveTransition(ctx, id, status, since, alert)
}
