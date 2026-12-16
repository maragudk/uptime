package service_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"maragu.dev/glue/oteltest"
	"maragu.dev/is"

	"app/model"
	"app/s4qltest"
	"app/servicetest"
)

func TestMonitor_ReceiveInbound(t *testing.T) {
	t.Parallel()

	t.Run("returns ErrCheckNotFound for an unknown ID, and for an outbound check's ID", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)

		is.Error(t, model.ErrCheckNotFound, e.Monitor.ReceiveInbound(t.Context(), "c_nope"))
		is.Error(t, model.ErrCheckNotFound, e.Monitor.ReceiveInbound(t.Context(), outbound.ID))
	})

	t.Run("keeps a check that's called within its interval up, without emails or writes", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		for range 5 {
			e.Clock.Advance(9 * time.Minute)
			is.NotError(t, e.Monitor.ReceiveInbound(t.Context(), c.ID))
			is.NotError(t, e.Monitor.Tick(t.Context()))
		}

		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		is.Equal(t, 0, len(e.Lettermint.Emails()))
		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("marks a check down as of its deadline and then up on a late call before any tick noticed, sending both emails", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)

		e.Clock.Advance(15 * time.Minute)
		is.NotError(t, e.Monitor.ReceiveInbound(t.Context(), c.ID))

		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Down: Backup", emails[0].Subject)
		is.True(t, strings.Contains(emails[0].Text, "since 2026-12-16 12:11:00 UTC"), emails[0].Text)
		is.Equal(t, "Up: Backup", emails[1].Subject)
		is.True(t, strings.Contains(emails[1].Text, "since 2026-12-16 12:15:00 UTC"), emails[1].Text)
		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
	})

	t.Run("saves a change to up and sends its email even when the call's context is cancelled", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)
		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		is.NotError(t, e.Monitor.ReceiveInbound(ctx, c.ID))

		is.Equal(t, 2, len(e.Lettermint.Emails()))
		checks, err := e.DB.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, model.StatusUp, checks[0].Status)
	})
}

func TestMonitor_Tick_inbound(t *testing.T) {
	t.Parallel()

	t.Run("marks a check down once no call has arrived within its interval plus 10%, sending one email", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)

		// Exactly the interval and slack is still in time
		e.Clock.Advance(11 * time.Minute)
		deadline := e.Clock.Now()
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		is.Equal(t, 0, len(e.Lettermint.Emails()))

		e.Clock.Advance(time.Second)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		// The check is down as of its deadline
		c = getCheck(t, e, c.ID)
		is.Equal(t, model.StatusDown, c.Status)
		is.True(t, deadline.Equal(c.Since))
		emails := e.Lettermint.Emails()
		is.Equal(t, 1, len(emails))
		is.Equal(t, "Down: Backup", emails[0].Subject)
		is.True(t, strings.Contains(emails[0].Text, "the inbound check with ID "+string(c.ID)), emails[0].Text)

		for range 5 {
			tick(t, e)
		}
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("marks a down check up on the next call, sending one email", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)
		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)

		is.NotError(t, e.Monitor.ReceiveInbound(t.Context(), c.ID))
		is.NotError(t, e.Monitor.ReceiveInbound(t.Context(), c.ID))

		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)
		emails := e.Lettermint.Emails()
		is.Equal(t, 2, len(emails))
		is.Equal(t, "Up: Backup", emails[1].Subject)
	})

	t.Run("restarts every check's clock on a restart, so there's no false alarm", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)

		e.Clock.Advance(10 * time.Minute)
		e.Restart(t)
		e.Clock.Advance(10 * time.Minute)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, model.StatusUp, getCheck(t, e, c.ID).Status)

		e.Clock.Advance(2 * time.Minute)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})

	t.Run("keeps a check that was down before a restart down, without a new email", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)
		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		e.Restart(t)
		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		is.Equal(t, model.StatusDown, getCheck(t, e, c.ID).Status)
		is.Equal(t, 1, len(e.Lettermint.Emails()))
	})
}

// TestMonitor_Tick_inboundSpans doesn't run in parallel, since it records the spans of the global
// tracer provider.
func TestMonitor_Tick_inboundSpans(t *testing.T) {
	t.Run("records one root span per missed deadline", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)

		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.NotError(t, e.Monitor.Tick(t.Context()))

		spans := rootSpans(sr, "uptime.inbound_deadline_missed")
		is.Equal(t, 1, len(spans))

		attrs := spans[0].Attributes()
		is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.id", string(c.ID))))
		is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.name", "Backup")))
		is.True(t, oteltest.HasAttribute(attrs, attribute.Bool("uptime.check.state_changed", true)))
		is.Equal(t, 1, len(childSpansOf(sr, spans[0], "lettermint.send")))
	})
}
