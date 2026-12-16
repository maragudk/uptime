// Package service holds the business logic of uptime: running the checks, and alerting on changes.
package service

import (
	"context"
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
	Ping(ctx context.Context) error
	Migrate(ctx context.Context) error
	GetChecks(ctx context.Context) ([]model.Check, error)
	CreateCheck(ctx context.Context, c model.Check) error
	UpdateCheck(ctx context.Context, c model.Check) error
	DeleteCheck(ctx context.Context, id model.ID) error
	SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert *model.Alert) error
	GetAlerts(ctx context.Context) ([]model.Alert, error)
	DeleteAlert(ctx context.Context, id model.ID) error
}

// alertSender sends an alert to a human.
type alertSender interface {
	SendAlert(ctx context.Context, a model.Alert) error
}

// Monitor runs the checks, and alerts when one changes between up and down.
//
// The checks and the unsent alerts are kept in memory as well as in the database, and the database is
// written only when a check changes between up and down, when an alert about that has been sent, and
// when check configuration changes. Each change of a check is saved together with its alert before the
// alert is sent, so a crash can make an alert go out twice, but never lose it.
type Monitor struct {
	client            *http.Client
	clock             Clock
	db                database
	deadMansSwitchURL string
	log               *slog.Logger
	ready             atomic.Bool
	sender            alertSender
	tracer            trace.Tracer

	// mu guards checks and alerts, and is held while changing them in the database too, so memory and
	// the database change in the same order.
	mu     sync.Mutex
	checks map[model.ID]*checkState
	alerts []*unsentAlert
}

// checkState is a check, and what's known about it only in memory.
type checkState struct {
	model.Check

	// lastCall is when an inbound check was last called, or when this instance started, or the check was
	// created, whichever is later.
	lastCall time.Time
}

// unsentAlert is an alert saved in the database, which hasn't been deleted from it yet.
type unsentAlert struct {
	model.Alert

	// sent is true once the alert has been sent, but deleting it from the database failed.
	sent bool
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
		log:               opts.Log,
		sender:            opts.Sender,
		tracer:            otel.Tracer("app/service"),
	}
}

// Start the monitor by preparing it with [Monitor.Prepare], and then running a [Monitor.Tick] at once
// and once a minute after that, until the context is done.
func (m *Monitor) Start(ctx context.Context) error {
	m.log.Info("Waiting for the database lease")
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
		m.Tick(ctx)

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Prepare the monitor by waiting until the database serves, which is when this instance holds its
// lease, migrating it, and loading the checks and the unsent alerts. The monitor is ready after that.
// Every inbound check's clock starts now.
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
	m.alerts = nil
	for _, a := range alerts {
		m.alerts = append(m.alerts, &unsentAlert{Alert: a})
	}
	m.mu.Unlock()

	m.ready.Store(true)
	return nil
}

// Ready is true once the monitor is prepared, see [Monitor.Prepare].
func (m *Monitor) Ready() bool {
	return m.ready.Load()
}

// Tick runs everything that runs once a minute: it sends the alerts that couldn't be sent before, calls
// the dead man's switch, runs every outbound check, and checks the inbound checks' deadlines. It returns
// when all of that is done. Ticks must not overlap.
func (m *Monitor) Tick(ctx context.Context) {
	m.sendUnsentAlertsInTick(ctx)

	var wg sync.WaitGroup

	wg.Go(func() {
		m.callDeadMansSwitch(ctx)
	})

	for _, c := range m.getChecksOfKind(model.KindOutbound) {
		wg.Go(func() {
			m.runOutboundCheck(ctx, c)
		})
	}

	wg.Wait()

	// Nothing more to do when shutting down, and a check that failed because of it isn't down.
	if ctx.Err() != nil {
		return
	}

	m.checkInboundDeadlines(ctx)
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

// transitionLocked changes the given check to the given status, which must differ from its current
// one. The change is saved together with an alert about it, and the unsent alerts are sent after that.
// Only an error from saving the change is returned, and nothing has changed then.
// The caller must hold mu.
func (m *Monitor) transitionLocked(ctx context.Context, st *checkState, status model.Status) error {
	now := m.clock.Now()

	alert := model.Alert{
		ID:        model.NewID("a_"),
		CheckID:   st.ID,
		CheckKind: st.Kind,
		CheckName: st.Name,
		Status:    status,
		Time:      now,
	}

	if err := m.db.SaveTransition(ctx, st.ID, status, now, &alert); err != nil {
		m.log.Error("Error saving check transition", "check_id", st.ID, "status", status, "error", err)
		return err
	}

	m.log.Info("Check changed", "check_id", st.ID, "name", st.Name, "status", status)

	st.Status = status
	st.Since = now
	m.alerts = append(m.alerts, &unsentAlert{Alert: alert})

	m.sendUnsentAlertsLocked(ctx)
	return nil
}

// sendUnsentAlertsInTick in a span of their own, if there are any.
func (m *Monitor) sendUnsentAlertsInTick(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.alerts) == 0 {
		return
	}

	ctx, span := m.tracer.Start(ctx, "uptime.send_unsent_alerts", trace.WithNewRoot())
	defer span.End()

	m.sendUnsentAlertsLocked(ctx)
}

// sendUnsentAlertsLocked oldest first, deleting each from the database once sent.
// It stops at the first alert that can't be sent, so alerts are sent in order, and the rest are tried
// again on the next tick. An alert that was sent but couldn't be deleted isn't sent again.
// The caller must hold mu.
func (m *Monitor) sendUnsentAlertsLocked(ctx context.Context) {
	for len(m.alerts) > 0 {
		a := m.alerts[0]

		if !a.sent {
			if err := m.sender.SendAlert(ctx, a.Alert); err != nil {
				m.log.Error("Error sending alert, trying again next tick", "alert_id", a.ID, "error", err)
				return
			}
			a.sent = true
		}

		if err := m.db.DeleteAlert(ctx, a.ID); err != nil {
			m.log.Error("Error deleting sent alert, trying again next tick", "alert_id", a.ID, "error", err)
			return
		}

		m.alerts = m.alerts[1:]
	}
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
var errNotReady = errors.New("not ready, waiting for the database lease")
