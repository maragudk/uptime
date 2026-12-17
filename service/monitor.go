// Package service holds the business logic of uptime: running the checks, and alerting on changes.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"maragu.dev/errors"

	"app/model"
)

// database the [Monitor] keeps checks and unsent alerts in.
type database interface {
	// Ping waits until the database serves, or the context is done.
	Ping(ctx context.Context) error
	// Serving returns nil if the database serves now, without waiting.
	Serving(ctx context.Context) error
	Migrate(ctx context.Context) error
	GetChecks(ctx context.Context) ([]model.Check, error)
	CreateCheck(ctx context.Context, c model.Check) error
	UpdateCheck(ctx context.Context, c model.Check) error
	DeleteCheck(ctx context.Context, id model.ID) error
	SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error
	GetAlerts(ctx context.Context) ([]model.Alert, error)
	DeleteAlert(ctx context.Context, id model.ID) error
}

// alertSender sends an alert to a human, under an idempotency key, so sending it again under the same key
// doesn't send it twice, for as long as the sender remembers the key. An error matching [errAlertRejected] means the alert can never be sent,
// [errKeyBusy] that an earlier send under the key is still going on, and [errKeyUnusable] that the alert
// can't be sent under the key.
type alertSender interface {
	SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error
}

var (
	// errAlertRejected is matched by the error of an alert that can't be sent, however often it's tried.
	errAlertRejected = errors.New("alert rejected")

	// errKeyBusy is matched by the error of an alert sent under an idempotency key while an earlier send
	// under the key is still going on.
	errKeyBusy = errors.New("idempotency key busy")

	// errKeyUnusable is matched by the error of an alert sent under an idempotency key it can't be sent
	// under, for example because an earlier send under the key may have sent it, or sent something else.
	errKeyUnusable = errors.New("idempotency key unusable")
)

// Monitor runs the checks, and alerts when one changes between up and down.
//
// A change is first recorded in memory, then saved in the database together with an alert about it, and
// the alert is sent and deleted from the database after that, all in the order the changes happened.
// Saving and sending that fail are tried again on the next tick. So a crash can make an alert go out
// twice, but once it's saved, never lose it. The database is written only for those changes and alerts,
// and when check configuration changes.
//
// A tick doesn't call the dead man's switch while an alert has waited more than 5 minutes to be sent,
// counted from the time of the change it's about, whatever holds it up, so whoever watches the dead man's
// switch notices that alerts don't go out. An alert that can never be sent is dropped, so it doesn't hold
// up the ones after it, but it counts as waiting for as long as the monitor lives. That's in memory only,
// so a new monitor forgets it.
//
// An alert is sent under its ID as the idempotency key, so a resend after a crash usually doesn't make it
// go out twice. When the key can't be used, or an earlier send under it has been going on for a minute, the
// alert is sent under the next key, its ID with "-1", "-2", and so on, accepting that it may go out twice,
// so a key doesn't hold up the alerts for long. If a send under the key failed before, and so may have sent
// the alert, the next key waits until that failure is a minute old, and twice as long for every such key
// after that, up to an hour, so a sender that keeps failing after sending sends few copies. Up to 3 keys of
// an alert are tried per delivery. Which key is next is in memory only, so a new monitor starts again from
// the ID, and moves past the keys it can't use.
type Monitor struct {
	client            *http.Client
	clock             Clock
	db                database
	deadMansSwitchURL string
	log               *slog.Logger
	ready             atomic.Bool
	sender            alertSender
	tracer            trace.Tracer

	// mu guards checks, unsaved, unsent, rejected, and changes to whether an unsent alert was sent. It's
	// never held while saving changes or sending alerts.
	mu      sync.Mutex
	checks  map[model.ID]*checkState
	unsaved []*transition
	unsent  []*unsentAlert

	// rejected is the time of the oldest alert dropped as it can never be sent, or zero if there's none.
	rejected time.Time

	// configMu is held while changing check configuration, so one change runs at a time.
	configMu sync.Mutex

	// deliverLock is held while saving changes and sending alerts, so one deliverer runs at a time. It holds
	// a value while held, which makes waiting for it something that can be given up.
	deliverLock chan struct{}
}

// checkState is a check, and what's known about it only in memory.
type checkState struct {
	model.Check

	// lastCall is when an inbound check was last called, or when this instance started, or the check was
	// created, whichever is later.
	lastCall time.Time
}

// transition of a check that hasn't been saved yet, with the alert about it.
type transition struct {
	alert  model.Alert
	parent trace.SpanContext // parent of the spans of the first attempt to save it
}

// unsentAlert is an alert saved in the database, which hasn't been deleted from it yet.
type unsentAlert struct {
	model.Alert
	parent trace.SpanContext // parent of the span of the first attempt to send it

	// sent is true once the alert has been sent, or dropped as it can never be sent, but deleting it from
	// the database failed. Only the deliverer changes it, so the deliverer reads it without holding mu.
	sent bool

	// key is the number of the idempotency key to send the alert under next, see [idempotencyKey]. busySince
	// is when a send under it first found an earlier one still going on, since the last other answer, and
	// failedSince when a send under it first failed otherwise, or zero. unsureKeys counts the keys left after
	// such a failure. Only the deliverer uses them.
	key         int
	busySince   time.Time
	failedSince time.Time
	unsureKeys  int
}

// NewMonitorOptions for [NewMonitor].
// A nil Clock is the system clock, and a nil Log discards.
type NewMonitorOptions struct {
	Clock             Clock
	DB                database
	DeadMansSwitchURL string
	Log               *slog.Logger
	Sender            alertSender
}

// NewMonitor which isn't ready until [Monitor.Prepare] or [Monitor.Start].
func NewMonitor(opts NewMonitorOptions) *Monitor {
	if opts.Clock == nil {
		opts.Clock = systemClock{}
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}

	return &Monitor{
		client: &http.Client{
			Transport: otelhttp.NewTransport(http.DefaultTransport.(*http.Transport).Clone()),
		},
		clock:             opts.Clock,
		db:                opts.DB,
		deadMansSwitchURL: opts.DeadMansSwitchURL,
		deliverLock:       make(chan struct{}, 1),
		log:               opts.Log,
		sender:            opts.Sender,
		tracer:            otel.Tracer("app/service"),
	}
}

// Start the monitor by preparing it with [Monitor.Prepare], and then running a [Monitor.Tick] at once
// and once a minute after that, until the context is done or a tick fails. Once the context is done, it
// tries for at most 5 seconds to save the changes and send the alerts that are left, before returning.
func (m *Monitor) Start(ctx context.Context) error {
	m.log.Info("Waiting for the database to serve")
	if err := m.Prepare(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	m.log.Info("Started monitoring")

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		// A tick returns no error once the context is done.
		if err := m.Tick(ctx); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			m.flush(ctx)
			return nil
		case <-ticker.C:
		}
	}
}

// flush the changes and alerts that are left, giving up after 5 seconds, so a database or alert sender
// that hangs doesn't hold up stopping. A change recorded while a cancelled tick delivered is saved this
// way, which would be lost otherwise.
func (m *Monitor) flush(ctx context.Context) {
	ctx, cancel := m.clock.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	// Like a tick, it does nothing if the database doesn't serve, since another instance may have taken over.
	if err := m.db.Serving(ctx); err != nil {
		m.log.Error("Database doesn't serve, leaving what's left to the next instance", "error", err)
		return
	}

	m.deliverLeftovers(ctx)

	if m.hasUnsaved() {
		m.log.Error("Stopping with check changes that aren't known to be saved, whose alerts may be lost")
	}
}

// Prepare the monitor by waiting until the database serves, migrating it, and loading the checks and the
// unsent alerts. The monitor is ready after that. Every inbound check's clock starts now.
func (m *Monitor) Prepare(ctx context.Context) error {
	if err := m.db.Ping(ctx); err != nil {
		return err
	}

	if err := m.db.Migrate(ctx); err != nil {
		return err
	}

	checks, err := m.db.GetChecks(ctx)
	if err != nil {
		return err
	}

	alerts, err := m.db.GetAlerts(ctx)
	if err != nil {
		return err
	}

	now := m.clock.Now()

	m.mu.Lock()
	m.checks = map[model.ID]*checkState{}
	for _, c := range checks {
		m.checks[c.ID] = &checkState{Check: c, lastCall: now}
	}
	m.unsaved = nil
	m.unsent = nil
	for _, a := range alerts {
		m.unsent = append(m.unsent, &unsentAlert{Alert: a})
	}
	m.mu.Unlock()

	m.ready.Store(true)
	return nil
}

// Ready is true once the monitor is prepared, see [Monitor.Prepare], until a tick finds that the database
// doesn't serve anymore.
func (m *Monitor) Ready() bool {
	return m.ready.Load()
}

// Tick runs everything that runs once a minute: it calls the dead man's switch, unless an alert waits or
// was rejected, see [Monitor], and meanwhile saves the changes and sends the alerts that are left from
// before, and then checks the inbound checks' deadlines and runs every outbound check. It returns when all
// of that is done. Ticks must not overlap.
//
// If the database doesn't serve, the tick does nothing else, the monitor isn't ready anymore, and the
// error is returned, since nothing can be saved, and another instance may have taken over.
func (m *Monitor) Tick(ctx context.Context) error {
	if err := m.db.Serving(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		m.ready.Store(false)
		m.log.Error("Database doesn't serve anymore", "error", err)
		return errors.Wrap(err, "database doesn't serve anymore")
	}

	var wg sync.WaitGroup

	// Whether to call it is decided first, so what's sent or rejected in this tick counts from the next one,
	// and the call doesn't wait for anything else.
	pauseReason := m.deadMansSwitchPauseReason()
	wg.Go(func() {
		m.callDeadMansSwitch(ctx, pauseReason)
	})

	m.deliverLeftovers(ctx)

	wg.Go(func() {
		m.checkInboundDeadlines(ctx)
	})

	for _, c := range m.getChecksOfKind(model.KindOutbound) {
		wg.Go(func() {
			m.runOutboundCheck(ctx, c)
		})
	}

	wg.Wait()
	return nil
}

// deadMansSwitchPauseReason says why the dead man's switch isn't called now, or is empty if it is: an alert
// rejected since the monitor was created, or a change or alert that wasn't saved and sent, has waited more
// than 5 minutes.
func (m *Monitor) deadMansSwitchPauseReason() string {
	now := m.clock.Now()
	waitedTooLong := func(t time.Time) bool {
		return now.Sub(t) > 5*time.Minute
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.rejected.IsZero() && waitedTooLong(m.rejected) {
		return "alert rejected"
	}
	if slices.ContainsFunc(m.unsaved, func(t *transition) bool { return waitedTooLong(t.alert.Time) }) ||
		slices.ContainsFunc(m.unsent, func(a *unsentAlert) bool { return !a.sent && waitedTooLong(a.Time) }) {
		return "alert waited more than 5 minutes"
	}
	return ""
}

// getChecksOfKind from memory.
func (m *Monitor) getChecksOfKind(kind model.Kind) []model.Check {
	m.mu.Lock()
	defer m.mu.Unlock()

	var checks []model.Check
	for _, st := range m.checks {
		if st.Kind == kind {
			checks = append(checks, st.Check)
		}
	}
	return checks
}

// changeLocked the given check to the given status as of the given time, in memory, and queue the change
// and an alert about it to be saved and sent by [Monitor.deliver]. The span in the context becomes the
// parent of the spans of saving and sending it. Requires mu to be held.
func (m *Monitor) changeLocked(ctx context.Context, st *checkState, status model.Status, since time.Time) {
	st.Status = status
	st.Since = since

	m.unsaved = append(m.unsaved, &transition{
		alert: model.Alert{
			ID:        model.NewID("a_"),
			CheckID:   st.ID,
			CheckKind: st.Kind,
			CheckName: st.Name,
			Status:    status,
			Time:      since,
		},
		parent: trace.SpanContextFromContext(ctx),
	})

	m.log.Info("Check changed", "check_id", st.ID, "name", st.Name, "status", status)
}

// tryDeliver with [Monitor.deliverLocked], unless another deliverer is busy, which then delivers this
// change too, or the next tick does.
func (m *Monitor) tryDeliver(ctx context.Context) {
	for m.tryLockDeliver() {
		saved := m.deliverLocked(ctx)
		m.unlockDeliver()

		// A change recorded while delivering, whose deliverer found deliverLock held, is still unsaved. Saving
		// it now keeps it from waiting for the next tick, and from being lost if the instance stops before.
		if !saved || !m.hasUnsaved() {
			return
		}
	}
}

// hasUnsaved changes queued.
func (m *Monitor) hasUnsaved() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.unsaved) > 0
}

// tryLockDeliver takes deliverLock if it's free, and returns whether it did.
func (m *Monitor) tryLockDeliver() bool {
	select {
	case m.deliverLock <- struct{}{}:
		return true
	default:
		return false
	}
}

// lockDeliver waits until it takes deliverLock, or the context is done, and returns whether it took it.
func (m *Monitor) lockDeliver(ctx context.Context) bool {
	select {
	case m.deliverLock <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *Monitor) unlockDeliver() {
	<-m.deliverLock
}

// deliverLeftovers of earlier attempts, and changes no deliverer has picked up, in a span of their own if
// there are any. It gives up if the context is done before another deliverer is.
func (m *Monitor) deliverLeftovers(ctx context.Context) {
	if !m.lockDeliver(ctx) {
		return
	}

	m.mu.Lock()
	empty := len(m.unsaved) == 0 && len(m.unsent) == 0
	m.mu.Unlock()

	saved := true
	if !empty {
		var span trace.Span
		ctx, span = m.tracer.Start(ctx, "uptime.deliver_alerts", trace.WithNewRoot())
		defer span.End()
		saved = m.deliverLocked(ctx)
	}
	m.unlockDeliver()

	// A change recorded meanwhile, whose deliverer found deliverLock held, is still unsaved.
	if saved && m.hasUnsaved() {
		m.tryDeliver(ctx)
	}
}

// deliverLocked the queued changes by saving them with their alerts, and then sends the saved alerts and
// deletes them once sent, oldest first. Saving stops at the first change that can't be saved, and sending at
// the first alert that can't be sent, so everything happens in order. Changes recorded while sending are
// saved too, but once an alert can't be sent, no other is sent until the next delivery. An alert that was
// sent but couldn't be deleted isn't sent again, and an alert that can never be sent is dropped, see
// [Monitor]. It returns whether every change was saved. Requires deliverLock to be held.
func (m *Monitor) deliverLocked(ctx context.Context) bool {
	sending := true
	for {
		saved := m.saveLocked(ctx)
		if sending {
			sending = m.sendLocked(ctx)
		}
		if !saved || !m.hasUnsaved() {
			return saved
		}
	}
}

// saveLocked the queued changes with their alerts, oldest first, and returns whether all were saved.
// Requires deliverLock to be held.
func (m *Monitor) saveLocked(ctx context.Context) bool {
	for {
		m.mu.Lock()
		if len(m.unsaved) == 0 {
			m.mu.Unlock()
			return true
		}
		t := m.unsaved[0]
		m.mu.Unlock()

		saveCtx := withParent(ctx, &t.parent)
		a := t.alert
		err := m.db.SaveTransition(saveCtx, a.CheckID, a.Status, a.Time, a)
		if err != nil && !errors.Is(err, model.ErrCheckNotFound) {
			m.log.Error("Error saving check change, trying again next tick", "check_id", a.CheckID, "error", err)
			return false
		}

		m.mu.Lock()
		m.unsaved = m.unsaved[1:]
		if err == nil {
			m.unsent = append(m.unsent, &unsentAlert{Alert: a, parent: trace.SpanContextFromContext(saveCtx)})
		}
		m.mu.Unlock()

		if err != nil {
			m.log.Info("Check was removed before its change was saved, dropping the change", "check_id", a.CheckID)
		}
	}
}

// sendLocked the saved alerts, oldest first, deleting each once sent, and returns whether all were sent.
// Sending stops at the first alert that can't be sent. An alert that was sent but can't be deleted stays
// queued, without holding up the ones after it. Requires deliverLock to be held.
func (m *Monitor) sendLocked(ctx context.Context) bool {
	for i := 0; ; {
		m.mu.Lock()
		if i == len(m.unsent) {
			m.mu.Unlock()
			return true
		}
		a := m.unsent[i]
		m.mu.Unlock()

		if !a.sent {
			err := m.sendAlert(ctx, a)
			rejected := errors.Is(err, errAlertRejected)
			if err != nil && !rejected {
				m.log.Error("Error sending alert, trying again next tick", "alert_id", a.ID, "error", err)
				return false
			}
			if rejected {
				m.log.Error("Alert rejected, dropping it, but counting it as waiting for as long as the monitor lives",
					"alert_id", a.ID, "check_id", a.CheckID, "status", a.Status, "error", err)
			}

			// Both change together, so the alert never looks like it's neither waiting nor rejected.
			m.mu.Lock()
			if rejected && (m.rejected.IsZero() || a.Time.Before(m.rejected)) {
				m.rejected = a.Time
			}
			a.sent = true
			m.mu.Unlock()
		}

		if err := m.db.DeleteAlert(ctx, a.ID); err != nil {
			m.log.Error("Error deleting sent alert, trying again next tick", "alert_id", a.ID, "error", err)
			i++
			continue
		}

		m.mu.Lock()
		m.unsent = slices.Delete(m.unsent, i, i+1)
		m.mu.Unlock()
	}
}

// sendAlert under its next idempotency key, moving on to the next keys as described in [Monitor].
// Requires deliverLock to be held.
func (m *Monitor) sendAlert(ctx context.Context, a *unsentAlert) error {
	ctx = withParent(ctx, &a.parent)

	var err error
	for range 3 {
		key := idempotencyKey(a.ID, a.key)
		err = m.sender.SendAlert(ctx, a.Alert, key)
		now := m.clock.Now()
		if !errors.Is(err, errKeyBusy) {
			a.busySince = time.Time{}
		}

		switch {
		case errors.Is(err, errKeyBusy):
			if a.busySince.IsZero() {
				a.busySince = now
			}
			if now.Sub(a.busySince) < time.Minute {
				return err
			}
		case errors.Is(err, errKeyUnusable):
			if !a.failedSince.IsZero() {
				if now.Sub(a.failedSince) < min(time.Minute<<min(a.unsureKeys, 6), time.Hour) {
					return err
				}
				a.unsureKeys++
			}
		default:
			if err != nil && a.failedSince.IsZero() {
				a.failedSince = now
			}
			return err
		}

		a.key++
		a.busySince, a.failedSince = time.Time{}, time.Time{}
		m.log.Error("Alert can't be sent under its idempotency key, moving on to the next, so it may go out twice",
			"alert_id", a.ID, "key", key, "next_key", idempotencyKey(a.ID, a.key), "error", err)
	}
	return err
}

// idempotencyKey number n of the alert with the given ID: the ID, and after that the ID with "-n".
func idempotencyKey(id model.ID, n int) string {
	if n == 0 {
		return string(id)
	}
	return fmt.Sprint(id, "-", n)
}

// withParent span context for a first attempt, if there is one, which is then cleared, so later attempts
// are children of the span in the given context instead.
func withParent(ctx context.Context, parent *trace.SpanContext) context.Context {
	if !parent.IsValid() {
		return ctx
	}
	ctx = trace.ContextWithSpanContext(ctx, *parent)
	*parent = trace.SpanContext{}
	return ctx
}

// GetChecks with their status, oldest first.
func (m *Monitor) GetChecks() []model.Check {
	m.mu.Lock()
	defer m.mu.Unlock()

	checks := make([]model.Check, 0, len(m.checks))
	for _, st := range m.checks {
		checks = append(checks, st.Check)
	}
	slices.SortFunc(checks, func(a, b model.Check) int {
		if c := a.Created.Compare(b.Created); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return checks
}

// errNotReady is returned by operations called before the monitor is ready.
var errNotReady = errors.New("not ready")
