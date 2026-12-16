package service

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"app/model"
)

// ReceiveInbound call for the inbound check with the given ID, which restarts its clock, and changes it
// to up if it's down. The check's ID and name, and whether it changed, are set on the span in the
// context.
// Returns [model.ErrCheckNotFound] if there is no inbound check with the ID. An error saving the change
// to up is logged and not returned, since the call was received all the same.
func (m *Monitor) ReceiveInbound(ctx context.Context, id model.ID) error {
	if !m.Ready() {
		return errNotReady
	}

	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("uptime.check.id", string(id)))

	m.mu.Lock()
	defer m.mu.Unlock()

	st, ok := m.checks[id]
	if !ok || st.Kind != model.KindInbound {
		return model.ErrCheckNotFound
	}
	span.SetAttributes(attribute.String("uptime.check.name", st.Name))

	st.lastCall = m.clock.Now()

	if st.Status == model.StatusUp {
		span.SetAttributes(attribute.Bool("uptime.check.state_changed", false))
		return nil
	}

	if err := m.transitionLocked(ctx, st, model.StatusUp); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "saving transition failed")
		span.SetAttributes(attribute.Bool("uptime.check.state_changed", false))
		return nil
	}
	span.SetAttributes(attribute.Bool("uptime.check.state_changed", true))
	return nil
}

// checkInboundDeadlines of the inbound checks that are up, changing each to down if no call has arrived
// within its interval and slack. Each missed deadline is a root span.
func (m *Monitor) checkInboundDeadlines(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock.Now()

	for _, st := range m.checks {
		if st.Kind != model.KindInbound || st.Status != model.StatusUp {
			continue
		}

		if now.Sub(st.lastCall) <= st.Interval+st.Slack() {
			continue
		}

		m.missDeadlineLocked(ctx, st)
	}
}

// missDeadlineLocked of the given inbound check, changing it to down. The caller must hold mu.
func (m *Monitor) missDeadlineLocked(ctx context.Context, st *checkState) {
	ctx, span := m.tracer.Start(ctx, "uptime.inbound_deadline_missed", trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("uptime.check.id", string(st.ID)),
		attribute.String("uptime.check.name", st.Name),
		attribute.String("uptime.check.interval", st.Interval.String()),
		attribute.String("uptime.check.last_call", st.lastCall.UTC().Format("2006-01-02T15:04:05.000Z")),
	))
	defer span.End()

	if err := m.transitionLocked(ctx, st, model.StatusDown); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "saving transition failed")
		span.SetAttributes(attribute.Bool("uptime.check.state_changed", false))
		return
	}
	span.SetAttributes(attribute.Bool("uptime.check.state_changed", true))
}
