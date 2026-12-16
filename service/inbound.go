package service

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"app/model"
)

// ReceiveInbound call for the inbound check with the given ID, which restarts its clock, and changes it
// to up if it's down. If the check missed its deadline before this call without that being noticed
// yet, it changes to down as of the deadline first. The check's ID and name, and whether it changed, are
// set on the span in the context.
//
// The change is saved and its alert sent before returning, unless something else is saving and sending
// already, which then does it, or the next tick does. Saving and sending aren't cancelled with the
// context, since a change that's recorded should be saved however the call ends.
//
// Returns [model.ErrCheckNotFound] if there is no inbound check with the ID.
func (m *Monitor) ReceiveInbound(ctx context.Context, id model.ID) error {
	if !m.Ready() {
		return errNotReady
	}

	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("uptime.check.id", string(id)))

	m.mu.Lock()
	st, ok := m.checks[id]
	if !ok || st.Kind != model.KindInbound {
		m.mu.Unlock()
		return model.ErrCheckNotFound
	}
	span.SetAttributes(attribute.String("uptime.check.name", st.Name))

	now := m.clock.Now()
	var changed bool
	if deadline := st.deadline(); st.Status == model.StatusUp && now.After(deadline) {
		m.changeLocked(ctx, st, model.StatusDown, deadline)
		changed = true
	}
	if st.Status == model.StatusDown {
		m.changeLocked(ctx, st, model.StatusUp, now)
		changed = true
	}
	st.lastCall = now
	m.mu.Unlock()

	span.SetAttributes(attribute.Bool("uptime.check.state_changed", changed))
	if changed {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		m.tryDeliver(ctx)
	}
	return nil
}

// deadline of an inbound check, by which the next call must arrive: its interval and slack after the
// last call.
func (st *checkState) deadline() time.Time {
	return st.lastCall.Add(st.Interval + st.Slack())
}

// checkInboundDeadlines of the inbound checks that are up, changing each that has missed its deadline to
// down as of the deadline. Each missed deadline is a root span.
func (m *Monitor) checkInboundDeadlines(ctx context.Context) {
	m.mu.Lock()
	now := m.clock.Now()
	var missed []*checkState
	for _, st := range m.checks {
		if st.Kind == model.KindInbound && st.Status == model.StatusUp && now.After(st.deadline()) {
			missed = append(missed, st)
		}
	}
	m.mu.Unlock()

	for _, st := range missed {
		m.missDeadline(ctx, st)
	}
}

// missDeadline of the given inbound check, changing it to down, unless a call has arrived meanwhile.
func (m *Monitor) missDeadline(ctx context.Context, st *checkState) {
	ctx, span := m.tracer.Start(ctx, "uptime.inbound_deadline_missed", trace.WithNewRoot())
	defer span.End()

	m.mu.Lock()
	span.SetAttributes(
		attribute.String("uptime.check.id", string(st.ID)),
		attribute.String("uptime.check.name", st.Name),
		attribute.String("uptime.check.interval", st.Interval.String()),
		attribute.String("uptime.check.last_call", st.lastCall.UTC().Format(time.RFC3339Nano)),
	)
	// The check may have been called, changed, or removed since it was found to miss its deadline.
	current, ok := m.checks[st.ID]
	deadline := st.deadline()
	changed := ok && current == st && st.Status == model.StatusUp && m.clock.Now().After(deadline)
	if changed {
		m.changeLocked(ctx, st, model.StatusDown, deadline)
	}
	m.mu.Unlock()

	span.SetAttributes(attribute.Bool("uptime.check.state_changed", changed))
	if changed {
		m.tryDeliver(ctx)
	}
}
