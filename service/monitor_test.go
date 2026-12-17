package service_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hegel.dev/go/hegel"
	"maragu.dev/is"

	"app/model"
	"app/s4ql"
	"app/s4qltest"
	"app/service"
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

	t.Run("saves and sends what's left when the context is done, like a change recorded while a cancelled tick delivers", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Minute)
		is.NotError(t, err)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err = e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		sender := &blockingSender{
			alertSender: servicetest.NewSender(t, e.Lettermint),
			entered:     make(chan struct{}),
			release:     make(chan struct{}),
		}
		sender.armed.Store(true)
		m := newMonitorWithSender(t, e, sender)

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 1)
		go func() {
			errs <- m.Start(ctx)
		}()

		// The first tick blocks sending the outbound check's alert, while the inbound check misses its
		// deadline and is called, which records two changes the tick has to save. Then the tick is cancelled,
		// and the send fails.
		waitFor(t, sender.entered, "the first tick to send an alert")
		e.Clock.Advance(2 * time.Minute)
		is.NotError(t, m.ReceiveInbound(t.Context(), inbound.ID))
		cancel()
		close(sender.release)
		is.NotError(t, receive(t, errs, "the monitor to stop"))

		emails := e.Lettermint.Emails()
		is.Equal(t, 3, len(emails))
		is.Equal(t, "Down: "+target.URL, emails[0].Subject)
		is.Equal(t, "Down: Backup", emails[1].Subject)
		is.Equal(t, "Up: Backup", emails[2].Subject)

		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(alerts))
	})

	t.Run("leaves what's left when the context is done, if the database doesn't serve anymore", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailing(true)
		m := newMonitorWithSender(t, e, servicetest.NewSender(t, e.Lettermint))

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 1)
		go func() {
			errs <- m.Start(ctx)
		}()
		waitForAttempts(t, e, 1)

		// Another instance may have taken over, and sends the saved alert itself.
		is.NotError(t, e.DB.Close())
		e.Lettermint.SetFailing(false)
		cancel()
		is.NotError(t, receive(t, errs, "the monitor to stop"))
		is.Equal(t, 1, e.Lettermint.Attempts())
	})

	t.Run("gives up on what's left after 5 seconds, when sending an alert hangs", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		target, _ := newTarget(t, status(http.StatusInternalServerError))
		_, err := e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)
		e.Lettermint.SetFailing(true)
		sender := &hangingSender{alertSender: servicetest.NewSender(t, e.Lettermint), entered: make(chan struct{})}
		m := newMonitorWithSender(t, e, sender)

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 1)
		go func() {
			errs <- m.Start(ctx)
		}()
		waitForAttempts(t, e, 1)

		sender.armed.Store(true)
		cancel()
		waitFor(t, sender.entered, "the monitor to send the alert that's left")
		advanceAtTimeout(t, e, 5*time.Second)
		is.NotError(t, receive(t, errs, "the monitor to stop"))

		// The alert is still saved, for the next instance to send
		alerts, err := e.DB.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))
	})

	t.Run("gives up on what's left after 5 seconds, when another delivery hangs", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Minute)
		is.NotError(t, err)
		// The inbound check is down already, and its alert was sent.
		alert := model.Alert{ID: model.NewID("a_"), CheckID: inbound.ID, CheckKind: model.KindInbound, CheckName: "Backup",
			Status: model.StatusDown, Time: e.Clock.Now()}
		is.NotError(t, e.DB.SaveTransition(t.Context(), inbound.ID, model.StatusDown, alert.Time, alert))
		is.NotError(t, e.DB.DeleteAlert(t.Context(), alert.ID))

		// The first tick waits in a call of the outbound check's target until it's cancelled.
		inCall := make(chan struct{})
		var once sync.Once
		target, _ := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(inCall) })
			<-r.Context().Done()
		})
		_, err = e.Monitor.AddOutboundCheck(t.Context(), target.URL)
		is.NotError(t, err)

		sender := &blockingSender{
			alertSender: servicetest.NewSender(t, e.Lettermint),
			entered:     make(chan struct{}),
			release:     make(chan struct{}),
		}
		m := newMonitorWithSender(t, e, sender)

		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 1)
		go func() {
			errs <- m.Start(ctx)
		}()
		waitFor(t, inCall, "the first tick to call the outbound check")

		// An inbound call delivers its change, and hangs sending its alert.
		sender.armed.Store(true)
		received := make(chan error, 1)
		go func() {
			received <- m.ReceiveInbound(t.Context(), inbound.ID)
		}()
		waitFor(t, sender.entered, "the inbound call to send an alert")

		cancel()
		advanceAtTimeout(t, e, 5*time.Second)
		is.NotError(t, receive(t, errs, "the monitor to stop"))

		close(sender.release)
		is.NotError(t, receive(t, received, "the inbound call to return"))
	})
}

func newMonitorWithSender(t *testing.T, e *servicetest.Env, sender interface {
	SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error
}) *service.Monitor {
	t.Helper()

	return service.NewMonitor(service.NewMonitorOptions{
		Clock:             e.Clock,
		DB:                e.DB,
		DeadMansSwitchURL: e.DeadMansSwitch.URL,
		Log:               servicetest.NewLogger(t),
		Sender:            sender,
	})
}

// hangingSender of alerts which, once armed, blocks every send until its context is done.
type hangingSender struct {
	alertSender interface {
		SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error
	}
	armed   atomic.Bool
	entered chan struct{}
	once    sync.Once
}

func (s *hangingSender) SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error {
	if s.armed.Load() {
		s.once.Do(func() { close(s.entered) })
		<-ctx.Done()
		return ctx.Err()
	}
	return s.alertSender.SendAlert(ctx, a, idempotencyKey)
}

// waitFor the channel to be closed or receive, failing the test after a generous 10 seconds.
func waitFor(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-c:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for", what)
	}
}

// receive from the channel, failing the test after a generous 10 seconds.
func receive[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-c:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for", what)
		var zero T
		return zero
	}
}

// waitForAttempts to send emails, until there are at least the given number, failing the test after a
// generous 10 seconds.
func waitForAttempts(t *testing.T, e *servicetest.Env, n int) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for e.Lettermint.Attempts() < n {
		if time.Now().After(deadline) {
			t.Fatal("fewer than", n, "attempts to send emails within 10 seconds")
		}
		time.Sleep(time.Millisecond)
	}
}

// advanceAtTimeout the env's clock by the given duration, once a timeout of that duration is given out,
// so it ends.
func advanceAtTimeout(t *testing.T, e *servicetest.Env, d time.Duration) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for !slices.Contains(e.Clock.Timeouts(), d) {
		if time.Now().After(deadline) {
			t.Fatal("no timeout of", d, "within 10 seconds")
		}
		time.Sleep(time.Millisecond)
	}
	e.Clock.Advance(d)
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

// TestMonitor_alerts checks the alert guarantees of the spec against a reference model, for any sequence
// of events over a few checks: outbound targets that are up, down, or fail some attempts before
// answering, inbound calls, time moving past or short of deadlines, Lettermint taking alerts, failing with
// any status code that isn't about the alert, sending alerts but failing all the same, which blocks their
// idempotency keys, answering 409 for every key it has seen with each reason, or rejecting one check's
// alerts or every alert, the database
// failing to save or delete, or saving without saying so, configuration changes, and restarts on the same
// database. After every step:
//
//   - every check's status is what the model says, and a restart brings back the status in the database;
//   - every saved change is one the model made, and saved changes alternate between down and up;
//   - a change is only ever unsaved while saving fails, so it's lost only to a restart while the database
//     fails, or to its check's removal, which drops a change not yet saved, as designed;
//   - every alert that reaches Lettermint was saved first, with the same content, and each check's alerts
//     reach Lettermint in the order they were saved, without gaps;
//   - once Lettermint takes alerts, every alert the monitor knows is saved reaches it, whether saving and
//     deleting work or not, unless a send failed in this instance, since then the monitor may wait before
//     it moves on to a new idempotency key, or Lettermint has seen 3 keys of an alert;
//   - each alert's idempotency keys reach Lettermint in order, without skipping one;
//   - an alert reaches Lettermint again only after a restart, if it was never deleted, or after Lettermint
//     answered it with an error in the same instance, before any later alert of its check;
//   - a step that changes nothing writes nothing to the database;
//   - a tick calls the dead man's switch once, unless, before the tick, an alert Lettermint rejected in this
//     instance, or an alert the monitor holds without Lettermint answering it in this instance, had waited
//     more than 5 minutes since its time, and nothing else calls it.
//
// At the end, once the database and Lettermint work, one tick delivers every saved alert, or a few, an hour
// apart, if Lettermint has blocked idempotency keys, the database agrees with the monitor, and a restart and
// another tick send nothing and write nothing.
//
// The in-memory database runs many cases quickly, and s4ql runs fewer, but checks that the commits on S3
// follow the same rules.
func TestMonitor_alerts(t *testing.T) {
	t.Parallel()

	t.Run("holds the alert guarantees for any sequence of events, on an in-memory database", func(t *testing.T) {
		t.Parallel()

		env := newAlertEnv(t)
		hegel.Test(t, func(ht *hegel.T) {
			runAlertMachine(ht, env, newMemBackend())
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 100)))
	})

	t.Run("holds the alert guarantees for any sequence of events, on s4ql", func(t *testing.T) {
		t.Parallel()

		env := newAlertEnv(t)
		hegel.Test(t, func(ht *hegel.T) {
			runAlertMachine(ht, env, newS4QLBackend(ht.T))
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 10)))
	})
}

// database the monitor runs on.
type database interface {
	Ping(ctx context.Context) error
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

// backend of a database for the alert machine, which can restart it and count its commits.
type backend interface {
	db() database
	restart() database
	commits() int
	close()
}

// s4qlBackend is s4ql on the local S3 server.
type s4qlBackend struct {
	t        *testing.T
	instance *s4ql.Database
}

func newS4QLBackend(t *testing.T) *s4qlBackend {
	return &s4qlBackend{t: t, instance: s4qltest.NewDatabase(t)}
}

func (b *s4qlBackend) db() database {
	return b.instance
}

func (b *s4qlBackend) restart() database {
	b.instance = s4qltest.Restart(b.t, b.instance)
	return b.instance
}

func (b *s4qlBackend) commits() int {
	return s4qltest.CountCommits(b.t, b.instance)
}

func (b *s4qlBackend) close() {
	_ = b.instance.Close()
}

// memBackend is an in-memory database, which counts a commit for every statement or transaction that
// changes something.
type memBackend struct {
	mu        sync.Mutex
	checks    map[model.ID]model.Check
	alerts    map[model.ID]model.Alert
	committed int
}

func newMemBackend() *memBackend {
	return &memBackend{checks: map[model.ID]model.Check{}, alerts: map[model.ID]model.Alert{}}
}

func (b *memBackend) db() database      { return b }
func (b *memBackend) restart() database { return b }
func (b *memBackend) close()            {}

func (b *memBackend) commits() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed
}

func (b *memBackend) Ping(ctx context.Context) error    { return nil }
func (b *memBackend) Serving(ctx context.Context) error { return nil }
func (b *memBackend) Migrate(ctx context.Context) error { return nil }

func (b *memBackend) GetChecks(ctx context.Context) ([]model.Check, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Collect(maps.Values(b.checks)), nil
}

func (b *memBackend) CreateCheck(ctx context.Context, c model.Check) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.checks[c.ID]; ok {
		return errors.New("check exists")
	}
	b.checks[c.ID] = c
	b.committed++
	return nil
}

func (b *memBackend) UpdateCheck(ctx context.Context, c model.Check) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	old, ok := b.checks[c.ID]
	if !ok {
		return model.ErrCheckNotFound
	}
	updated := old
	updated.Name, updated.URL, updated.Interval = c.Name, c.URL, c.Interval
	if updated != old {
		b.checks[c.ID] = updated
		b.committed++
	}
	return nil
}

func (b *memBackend) DeleteCheck(ctx context.Context, id model.ID) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.checks[id]; !ok {
		return model.ErrCheckNotFound
	}
	delete(b.checks, id)
	b.committed++
	return nil
}

func (b *memBackend) SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.checks[id]
	if !ok {
		if _, ok := b.alerts[alert.ID]; ok {
			return nil
		}
		return model.ErrCheckNotFound
	}
	changed := c.Status != status || !c.Since.Equal(since)
	c.Status, c.Since = status, since
	b.checks[id] = c
	if _, ok := b.alerts[alert.ID]; !ok {
		b.alerts[alert.ID] = alert
		changed = true
	}
	if changed {
		b.committed++
	}
	return nil
}

func (b *memBackend) GetAlerts(ctx context.Context) ([]model.Alert, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	alerts := slices.Collect(maps.Values(b.alerts))
	slices.SortFunc(alerts, func(a, b model.Alert) int {
		if c := a.Time.Compare(b.Time); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return alerts, nil
}

func (b *memBackend) DeleteAlert(ctx context.Context, id model.ID) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.alerts[id]; ok {
		delete(b.alerts, id)
		b.committed++
	}
	return nil
}

// dbMode of the [spyDB], for saving changes and deleting alerts.
type dbMode string

const (
	dbHealthy        dbMode = "healthy"
	dbSavesFail      dbMode = "saves fail"
	dbDeletesFail    dbMode = "deletes fail"
	dbWritesFail     dbMode = "saves and deletes fail"
	dbOutcomeUnknown dbMode = "saves and deletes happen, but fail"
)

// spyDB between the monitor and its database, which fails saving changes and deleting alerts as its mode
// says, and records what's saved and deleted.
type spyDB struct {
	mu        sync.Mutex
	db        database
	mode      dbMode
	instance  int
	saved     []model.Alert     // in the order they were first saved
	savedIDs  map[model.ID]bool // of saved
	deletedIn map[model.ID]int  // instance in which an alert was first deleted
	known     map[model.ID]bool // saved alerts the monitor knows are saved: it was told so, or restarted since
}

func (s *spyDB) setMode(mode dbMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = mode
}

func (s *spyDB) getMode() dbMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

func (s *spyDB) getSaved() []model.Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.saved)
}

func (s *spyDB) deletedInstance(id model.ID) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i, ok := s.deletedIn[id]
	return i, ok
}

func (s *spyDB) getKnown() []model.ID {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []model.ID
	for _, a := range s.saved {
		if s.known[a.ID] {
			ids = append(ids, a.ID)
		}
	}
	return ids
}

func (s *spyDB) restart(db database) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.db = db
	s.instance++
	for _, a := range s.saved {
		s.known[a.ID] = true
	}
}

func (s *spyDB) inner() database {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db
}

func (s *spyDB) Ping(ctx context.Context) error    { return s.inner().Ping(ctx) }
func (s *spyDB) Serving(ctx context.Context) error { return s.inner().Serving(ctx) }
func (s *spyDB) Migrate(ctx context.Context) error { return s.inner().Migrate(ctx) }

func (s *spyDB) GetChecks(ctx context.Context) ([]model.Check, error) {
	return s.inner().GetChecks(ctx)
}

func (s *spyDB) CreateCheck(ctx context.Context, c model.Check) error {
	return s.inner().CreateCheck(ctx, c)
}

func (s *spyDB) UpdateCheck(ctx context.Context, c model.Check) error {
	return s.inner().UpdateCheck(ctx, c)
}

func (s *spyDB) DeleteCheck(ctx context.Context, id model.ID) error {
	return s.inner().DeleteCheck(ctx, id)
}

func (s *spyDB) GetAlerts(ctx context.Context) ([]model.Alert, error) {
	return s.inner().GetAlerts(ctx)
}

func (s *spyDB) SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error {
	mode := s.getMode()
	if mode == dbSavesFail || mode == dbWritesFail {
		return errors.New("oh no, saving failed")
	}

	if err := s.inner().SaveTransition(ctx, id, status, since, alert); err != nil {
		return err
	}

	s.mu.Lock()
	if !s.savedIDs[alert.ID] {
		s.savedIDs[alert.ID] = true
		s.saved = append(s.saved, alert)
	}
	s.mu.Unlock()

	if mode == dbOutcomeUnknown {
		return errors.New("oh no, saving maybe failed")
	}

	s.mu.Lock()
	s.known[alert.ID] = true
	s.mu.Unlock()
	return nil
}

func (s *spyDB) DeleteAlert(ctx context.Context, id model.ID) error {
	mode := s.getMode()
	if mode == dbDeletesFail || mode == dbWritesFail {
		return errors.New("oh no, deleting failed")
	}

	if err := s.inner().DeleteAlert(ctx, id); err != nil {
		return err
	}

	s.mu.Lock()
	if _, ok := s.deletedIn[id]; !ok {
		s.deletedIn[id] = s.instance
	}
	s.mu.Unlock()

	if mode == dbOutcomeUnknown {
		return errors.New("oh no, deleting maybe failed")
	}
	return nil
}

// targetMode of an outbound check's target.
type targetMode string

const (
	targetUp     targetMode = "up"
	targetDown   targetMode = "down"
	targetFlaky1 targetMode = "fails once, then up"
	targetFlaky2 targetMode = "fails twice, then up"
)

// targets of outbound checks, one per path, each answering as its mode says. There's a server for each
// of the at most three outbound checks, so that no server gets more than one call at a time, which keeps
// many cases from using up the local ports.
type targets struct {
	servers [3]*httptest.Server
	mu      sync.Mutex
	modes   map[string]targetMode
	fails   map[string]int
}

func newTargets(t *testing.T) *targets {
	ts := &targets{modes: map[string]targetMode{}, fails: map[string]int{}}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ts.mu.Lock()
		defer ts.mu.Unlock()

		mode := ts.modes[r.URL.Path]
		failures := map[targetMode]int{targetFlaky1: 1, targetFlaky2: 2}[mode]
		if mode == targetDown || ts.fails[r.URL.Path] < failures {
			ts.fails[r.URL.Path]++
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		ts.fails[r.URL.Path] = 0
		w.WriteHeader(http.StatusOK)
	})
	for i := range ts.servers {
		ts.servers[i] = httptest.NewServer(h)
		t.Cleanup(ts.servers[i].Close)
	}
	return ts
}

func (ts *targets) closeClientConnections() {
	for _, s := range ts.servers {
		s.CloseClientConnections()
	}
}

func (ts *targets) reset() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	clear(ts.modes)
	clear(ts.fails)
}

func (ts *targets) set(path string, mode targetMode) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.modes[path] = mode
	ts.fails[path] = 0
}

// modelCheck is the reference model of a check.
type modelCheck struct {
	model.Check
	server      int    // of an outbound check's target
	path        string // of an outbound check's target
	mode        targetMode
	lastCall    time.Time
	removed     bool
	transitions []*modelTransition
}

// deadline of an inbound check, computed apart from the code under test: 110% of the interval after the
// last call.
func (c *modelCheck) deadline() time.Time {
	return c.lastCall.Add(time.Duration(int64(c.Interval/time.Second)) * 1100 * time.Millisecond)
}

// modelTransition is a change of a check the model expects the monitor to make.
type modelTransition struct {
	status   model.Status
	since    time.Time
	name     string
	instance int

	// lost is true for a change the monitor couldn't save before a restart or its check's removal.
	lost bool

	// held is true for a change lost to its check's removal, which still waits until saving gets to it, see
	// [service.Monitor.RemoveCheck].
	held bool
}

// alertEnv is what the cases of an alert machine share: servers for the targets, Lettermint, and the dead
// man's switch. Sharing them, and closing their connections after each case, keeps many cases from using
// up the local ports.
type alertEnv struct {
	deadMansSwitch *servicetest.Counter
	lettermint     *servicetest.Lettermint
	targets        *targets
}

func newAlertEnv(t *testing.T) *alertEnv {
	return &alertEnv{
		deadMansSwitch: servicetest.NewCounter(t, http.StatusOK),
		lettermint:     servicetest.NewLettermint(t),
		targets:        newTargets(t),
	}
}

// alertMachine drives a monitor with hegel's stateful testing, and checks it against the model.
type alertMachine struct {
	t              *testing.T
	backend        backend
	spy            *spyDB
	clock          *servicetest.Clock
	lettermint     *servicetest.Lettermint
	deadMansSwitch *servicetest.Counter
	targets        *targets
	monitor        *service.Monitor

	checks          []*modelCheck
	nextPath        int
	instance        int
	lettermintFails bool

	// unsure is true once a step in this instance ran while Lettermint failed, until nothing is pending, since
	// the monitor may then wait before moving on to a new idempotency key of an alert whose send failed.
	unsure bool

	// rejected is the time of the oldest alert Lettermint rejected in this instance, or zero, which counts
	// as waiting.
	rejected time.Time

	// ticking is true during a step that ticks, and pause and maybePause say whether the tick should call
	// the dead man's switch, see [alertMachine.pauseReason].
	ticking    bool
	pause      string
	maybePause bool
	waits      bool // at the start of a tick, an alert the monitor holds waits

	answered     int                     // emails answered by Lettermint processed so far, in this case or before
	keys         int                     // idempotency keys Lettermint saw before this case
	lastAnswered map[model.ID]int        // instance in which Lettermint last accepted or rejected an alert
	lastReached  map[model.ID]int        // instance in which an alert last reached Lettermint, answered or not
	delivered    map[model.ID][]model.ID // per check, alert IDs in the order they first reached Lettermint
}

func runAlertMachine(ht *hegel.T, env *alertEnv, b backend) {
	env.targets.reset()
	env.lettermint.Reset()

	m := &alertMachine{
		t:              ht.T,
		backend:        b,
		spy:            &spyDB{db: b.db(), mode: dbHealthy, savedIDs: map[model.ID]bool{}, deletedIn: map[model.ID]int{}, known: map[model.ID]bool{}},
		clock:          servicetest.NewClock(),
		lettermint:     env.lettermint,
		deadMansSwitch: env.deadMansSwitch,
		targets:        env.targets,
		answered:       len(env.lettermint.Answered()),
		keys:           len(env.lettermint.Keys()),
		lastAnswered:   map[model.ID]int{},
		lastReached:    map[model.ID]int{},
		delivered:      map[model.ID][]model.ID{},
	}
	defer func() {
		env.targets.closeClientConnections()
		env.deadMansSwitch.CloseClientConnections()
		b.close()
	}()

	m.monitor = m.newMonitor()
	if err := m.monitor.Prepare(context.Background()); err != nil {
		ht.Fatal("error preparing monitor:", err)
	}

	hegel.RunStateful(ht, m)

	m.settle(ht)
}

func (m *alertMachine) newMonitor() *service.Monitor {
	return service.NewMonitor(service.NewMonitorOptions{
		Clock:             m.clock,
		DB:                m.spy,
		DeadMansSwitchURL: m.deadMansSwitch.URL,
		Log:               slog.New(slog.DiscardHandler),
		Sender:            servicetest.NewSender(m.t, m.lettermint),
	})
}

// live checks of the given kind, or of both if it's empty.
func (m *alertMachine) live(kind model.Kind) []*modelCheck {
	var checks []*modelCheck
	for _, c := range m.checks {
		if !c.removed && (kind == "" || c.Kind == kind) {
			checks = append(checks, c)
		}
	}
	return checks
}

// pick a live check of the given kind, or of both if it's empty, rejecting the rule if there is none.
func (m *alertMachine) pick(tc hegel.TestCase, kind model.Kind) *modelCheck {
	checks := m.live(kind)
	tc.Assume(len(checks) > 0)
	return checks[hegel.Draw(tc, hegel.Integers(0, len(checks)-1))]
}

// change a check in the model.
func (m *alertMachine) change(c *modelCheck, status model.Status, since time.Time) {
	c.Status, c.Since = status, since
	c.transitions = append(c.transitions, &modelTransition{status: status, since: since, name: c.Name, instance: m.instance})
}

// pending is true if the model has changes that may not be saved, or saved alerts that may not be
// deleted, which a tick tries again.
func (m *alertMachine) pending() bool {
	for _, a := range m.spy.getSaved() {
		if _, ok := m.spy.deletedInstance(a.ID); !ok {
			return true
		}
	}
	for _, c := range m.checks {
		for _, tr := range c.transitions {
			if !tr.lost && !m.isSaved(c, tr) {
				return true
			}
		}
	}
	return false
}

// isSaved is true if the given change of the check has been saved.
func (m *alertMachine) isSaved(c *modelCheck, tr *modelTransition) bool {
	for _, a := range m.spy.getSaved() {
		if a.CheckID == c.ID && a.Status == tr.status && a.Time.Equal(tr.since) {
			return true
		}
	}
	return false
}

// step of the machine: run it, and check the monitor against the model after it. If writes is false, the
// step must write nothing to the database. If delivers is true, the step saves and sends what's queued.
func (m *alertMachine) step(tc hegel.TestCase, writes, delivers bool, run func()) {
	before := m.backend.commits()
	calls := len(m.deadMansSwitch.Requests())
	fewKeys := m.fewKeys()
	unsure := m.unsure
	run()
	if after := m.backend.commits(); !writes && after != before {
		tc.Errorf("expected no commits for a step that changes nothing, but got %v", after-before)
	}
	m.checkDeliveries(tc)
	m.checkKeys(tc)
	m.checkDeadMansSwitch(tc, len(m.deadMansSwitch.Requests())-calls)
	m.checkStatuses(tc)
	m.checkSaved(tc, delivers)
	if delivers && !m.lettermintFails && fewKeys && !unsure {
		m.checkSent(tc)
	}
	if m.lettermintFails {
		m.unsure = true
	}
	if !m.pending() {
		m.unsure = false
	}
	// A delivery with saving working gets to every change.
	if delivers && (m.spy.getMode() == dbHealthy || m.spy.getMode() == dbDeletesFail) {
		m.forgetHeld()
	}
}

// fewKeys is true if Lettermint has seen fewer than 3 idempotency keys of every alert that wasn't deleted
// or answered in this instance. The monitor tries up to 3 keys of an alert per delivery, see
// [service.Monitor], and starts again from the first after a restart, so then it gets to a key Lettermint
// hasn't seen in one delivery.
func (m *alertMachine) fewKeys() bool {
	counts := map[model.ID]int{}
	for _, key := range m.lettermint.Keys()[m.keys:] {
		id, _, _ := alertOfKey(key)
		if _, ok := m.spy.deletedInstance(id); ok {
			continue
		}
		if last, ok := m.lastAnswered[id]; ok && last == m.instance {
			continue
		}
		counts[id]++
		if counts[id] >= 3 {
			return false
		}
	}
	return true
}

// alertOfKey returns the alert ID and number of an idempotency key, which is the ID for number 0, and the
// ID with "-n" for number n after that, and whether it's such a key.
func alertOfKey(key string) (model.ID, int, bool) {
	id, n, found := strings.Cut(key, "-")
	if !found {
		return model.ID(id), 0, true
	}
	number, err := strconv.Atoi(n)
	if err != nil || number < 1 || fmt.Sprint(number) != n {
		return model.ID(key), 0, false
	}
	return model.ID(id), number, true
}

// checkKeys Lettermint has seen in this case: each is a key of a saved alert, and it sees each alert's keys
// in order, without skipping one.
func (m *alertMachine) checkKeys(tc hegel.TestCase) {
	saved := map[model.ID]bool{}
	for _, a := range m.spy.getSaved() {
		saved[a.ID] = true
	}

	next := map[model.ID]int{}
	for _, key := range m.lettermint.Keys()[m.keys:] {
		id, n, ok := alertOfKey(key)
		if !ok || !saved[id] {
			tc.Errorf("Lettermint saw idempotency key %q, which isn't one of a saved alert", key)
			continue
		}
		if n != next[id] {
			tc.Errorf("Lettermint saw idempotency key %q of alert %v, but expected key number %v next", key, id, next[id])
		}
		next[id] = n + 1
	}
}

// forgetHeld changes of removed checks, which don't wait anymore.
func (m *alertMachine) forgetHeld() {
	for _, c := range m.checks {
		for _, tr := range c.transitions {
			tr.held = false
		}
	}
}

// startTick in the model, at the clock's time, before the model makes the tick's changes: decide whether
// the tick calls the dead man's switch, as the monitor does before it does anything else.
func (m *alertMachine) startTick() {
	m.ticking = true
	m.pause, m.maybePause = m.pauseReason()
	m.waits = len(m.waiting()) > 0
}

func (m *alertMachine) endTick() {
	m.ticking, m.pause, m.maybePause, m.waits = false, "", false, false
}

// pauseReason says why the monitor shouldn't call the dead man's switch now, or is empty if it should: an
// alert Lettermint rejected in this instance, or an alert the monitor holds, see [alertMachine.waiting],
// has waited more than 5 minutes since its time. maybe is true if only a change that may or may not still
// wait has waited that long.
func (m *alertMachine) pauseReason() (reason string, maybe bool) {
	now := m.clock.Now()
	waitedTooLong := func(t time.Time) bool {
		return now.Sub(t) > 5*time.Minute
	}

	if !m.rejected.IsZero() && waitedTooLong(m.rejected) {
		return "alert rejected", false
	}

	for _, t := range m.waiting() {
		if waitedTooLong(t) {
			return "alert waited more than 5 minutes", false
		}
	}

	for _, c := range m.checks {
		for _, tr := range c.transitions {
			if tr.held && waitedTooLong(tr.since) {
				maybe = true
			}
		}
	}
	return "", maybe
}

// waiting alerts the monitor certainly holds, as their times: changes that aren't saved and aren't lost,
// and saved alerts that weren't deleted, which Lettermint hasn't answered in this instance.
func (m *alertMachine) waiting() []time.Time {
	var times []time.Time
	for _, c := range m.checks {
		for _, tr := range c.transitions {
			if !tr.lost && !m.isSaved(c, tr) {
				times = append(times, tr.since)
			}
		}
	}
	for _, a := range m.spy.getSaved() {
		if _, ok := m.spy.deletedInstance(a.ID); ok {
			continue
		}
		if last, ok := m.lastAnswered[a.ID]; ok && last == m.instance {
			continue
		}
		times = append(times, a.Time)
	}
	return times
}

// checkDeadMansSwitch calls of a step: one for a tick, unless the model decided at its start that the
// monitor shouldn't call it, and none otherwise. If the model can't tell, either is fine.
func (m *alertMachine) checkDeadMansSwitch(tc hegel.TestCase, calls int) {
	if !m.ticking {
		if calls != 0 {
			tc.Errorf("expected no calls of the dead man's switch without a tick, but got %v", calls)
		}
		return
	}

	switch {
	case m.pause != "":
		tc.Event("a tick didn't call the dead man's switch, since " + m.pause)
		if calls != 0 {
			tc.Errorf("expected no calls of the dead man's switch, since %v, but got %v", m.pause, calls)
		}
	case m.maybePause:
		tc.Event("a tick may or may not call the dead man's switch")
		if calls > 1 {
			tc.Errorf("expected at most 1 call of the dead man's switch, but got %v", calls)
		}
	default:
		if m.waits {
			tc.Event("a tick called the dead man's switch while an alert waited at most 5 minutes")
		}
		if calls != 1 {
			tc.Errorf("expected 1 call of the dead man's switch, since no alert was rejected or waited more than 5 minutes, but got %v", calls)
		}
	}
}

// checkSent alerts: every alert the monitor knows is saved has reached Lettermint, whether saving other
// changes works or not.
func (m *alertMachine) checkSent(tc hegel.TestCase) {
	for _, id := range m.spy.getKnown() {
		if _, ok := m.lastAnswered[id]; !ok {
			tc.Errorf("alert %v is saved and Lettermint takes alerts, but it didn't reach Lettermint", id)
		}
	}
}

func (m *alertMachine) RuleAddOutboundCheck(tc hegel.TestCase) {
	tc.Assume(len(m.live(model.KindOutbound)) < 3)

	used := map[int]bool{}
	for _, c := range m.live(model.KindOutbound) {
		used[c.server] = true
	}
	server := 0
	for used[server] {
		server++
	}

	m.nextPath++
	path := "/" + fmt.Sprint(m.nextPath)
	mode := hegel.Draw(tc, hegel.SampledFrom([]targetMode{targetUp, targetDown, targetFlaky1, targetFlaky2}))
	m.targets.set(path, mode)

	m.step(tc, true, false, func() {
		c, err := m.monitor.AddOutboundCheck(context.Background(), m.targets.servers[server].URL+path)
		if err != nil {
			tc.Errorf("error adding outbound check: %v", err)
		}
		m.checks = append(m.checks, &modelCheck{Check: c, server: server, path: path, mode: mode})
	})
}

func (m *alertMachine) RuleAddInboundCheck(tc hegel.TestCase) {
	tc.Assume(len(m.live(model.KindInbound)) < 3)

	interval := time.Duration(hegel.Draw(tc, hegel.Integers(60, 3*60*60))) * time.Second

	m.step(tc, true, false, func() {
		c, err := m.monitor.AddInboundCheck(context.Background(), "Inbound "+fmt.Sprint(len(m.checks)), interval)
		if err != nil {
			tc.Errorf("error adding inbound check: %v", err)
		}
		m.checks = append(m.checks, &modelCheck{Check: c, lastCall: m.clock.Now()})
	})
}

func (m *alertMachine) RuleSetTarget(tc hegel.TestCase) {
	c := m.pick(tc, model.KindOutbound)
	c.mode = hegel.Draw(tc, hegel.SampledFrom([]targetMode{targetUp, targetDown, targetFlaky1, targetFlaky2}))
	m.targets.set(c.path, c.mode)
}

func (m *alertMachine) RuleChangeOutboundCheck(tc hegel.TestCase) {
	c := m.pick(tc, model.KindOutbound)
	m.nextPath++
	path := "/" + fmt.Sprint(m.nextPath)
	mode := hegel.Draw(tc, hegel.SampledFrom([]targetMode{targetUp, targetDown, targetFlaky1, targetFlaky2}))
	m.targets.set(path, mode)

	m.step(tc, true, false, func() {
		changed, err := m.monitor.ChangeOutboundCheck(context.Background(), c.ID, m.targets.servers[c.server].URL+path)
		if err != nil {
			tc.Errorf("error changing outbound check: %v", err)
		}
		c.Name, c.URL, c.path, c.mode = changed.URL, changed.URL, path, mode
	})
}

func (m *alertMachine) RuleChangeInboundCheck(tc hegel.TestCase) {
	c := m.pick(tc, model.KindInbound)
	name := hegel.Draw(tc, hegel.SampledFrom([]string{"", c.Name, "Renamed " + fmt.Sprint(len(m.checks))}))
	var interval time.Duration
	if hegel.Draw(tc, hegel.Booleans()) {
		interval = time.Duration(hegel.Draw(tc, hegel.Integers(60, 3*60*60))) * time.Second
	}

	newName, newInterval := c.Name, c.Interval
	if name != "" {
		newName = name
	}
	if interval != 0 {
		newInterval = interval
	}

	m.step(tc, newName != c.Name || newInterval != c.Interval, false, func() {
		if _, err := m.monitor.ChangeInboundCheck(context.Background(), c.ID, name, interval); err != nil {
			tc.Errorf("error changing inbound check: %v", err)
		}
		c.Name, c.Interval = newName, newInterval
	})
}

func (m *alertMachine) RuleRemoveCheck(tc hegel.TestCase) {
	c := m.pick(tc, "")

	m.step(tc, true, false, func() {
		if err := m.monitor.RemoveCheck(context.Background(), c.ID); err != nil {
			tc.Errorf("error removing check: %v", err)
		}
		c.removed = true
		for _, tr := range c.transitions {
			if !tr.lost && !m.isSaved(c, tr) {
				tr.lost, tr.held = true, true
			}
		}
	})
}

func (m *alertMachine) RuleTick(tc hegel.TestCase) {
	// Ticks are at least a second apart, and sometimes hours, as if the instance was paused.
	advance := hegel.Draw(tc, hegel.OneOf(
		hegel.Integers(1, 2*60),
		hegel.Integers(1, 4*60*60),
	))
	m.clock.Advance(time.Duration(advance) * time.Second)
	m.tick(tc)
}

func (m *alertMachine) RuleTickAtDeadline(tc hegel.TestCase) {
	c := m.pick(tc, model.KindInbound)
	at := c.deadline().Add(hegel.Draw(tc, hegel.SampledFrom([]time.Duration{-time.Nanosecond, 0, time.Nanosecond})))
	tc.Assume(at.After(m.clock.Now()))
	m.clock.Advance(at.Sub(m.clock.Now()))
	m.tick(tc)
}

// RuleTickAtAlertAge ticks when the oldest alert the monitor holds, or the oldest rejected alert, has
// waited exactly 5 minutes, or a nanosecond less or more.
func (m *alertMachine) RuleTickAtAlertAge(tc hegel.TestCase) {
	waiting := m.waiting()
	if !m.rejected.IsZero() {
		waiting = append(waiting, m.rejected)
	}
	tc.Assume(len(waiting) > 0)
	at := slices.MinFunc(waiting, time.Time.Compare).Add(5 * time.Minute)
	at = at.Add(hegel.Draw(tc, hegel.SampledFrom([]time.Duration{-time.Nanosecond, 0, time.Nanosecond})))
	tc.Assume(at.After(m.clock.Now()))
	m.clock.Advance(at.Sub(m.clock.Now()))
	m.tick(tc)
}

func (m *alertMachine) tick(tc hegel.TestCase) {
	now := m.clock.Now()
	pending := m.pending()
	m.startTick()
	defer m.endTick()

	var changed bool
	for _, c := range m.live("") {
		switch c.Kind {
		case model.KindInbound:
			if deadline := c.deadline(); c.Status == model.StatusUp && now.After(deadline) {
				m.change(c, model.StatusDown, deadline)
				changed = true
			}
		case model.KindOutbound:
			status := model.StatusUp
			if c.mode == targetDown {
				status = model.StatusDown
			}
			if c.Status != status {
				m.change(c, status, now)
				changed = true
			}
		}
	}

	m.step(tc, pending || changed, true, func() {
		if err := m.monitor.Tick(context.Background()); err != nil {
			tc.Errorf("error ticking: %v", err)
		}
	})
}

func (m *alertMachine) RuleReceiveInbound(tc hegel.TestCase) {
	c := m.pick(tc, model.KindInbound)
	advance := hegel.Draw(tc, hegel.Integers(int64(0), int64(c.Interval*2/time.Second)))
	m.clock.Advance(time.Duration(advance) * time.Second)
	now := m.clock.Now()

	var changed bool
	if deadline := c.deadline(); c.Status == model.StatusUp && now.After(deadline) {
		m.change(c, model.StatusDown, deadline)
		changed = true
	}
	if c.Status == model.StatusDown {
		m.change(c, model.StatusUp, now)
		changed = true
	}
	c.lastCall = now

	m.step(tc, changed, changed, func() {
		if err := m.monitor.ReceiveInbound(context.Background(), c.ID); err != nil {
			tc.Errorf("error receiving inbound call: %v", err)
		}
	})
}

func (m *alertMachine) RuleReceiveInboundForNoCheck(tc hegel.TestCase) {
	id := model.ID("c_nope")
	if outbound := m.live(model.KindOutbound); len(outbound) > 0 && hegel.Draw(tc, hegel.Booleans()) {
		id = outbound[0].ID
	}

	m.step(tc, false, false, func() {
		if err := m.monitor.ReceiveInbound(context.Background(), id); !errors.Is(err, model.ErrCheckNotFound) {
			tc.Errorf("expected ErrCheckNotFound for a call for no inbound check, but got %v", err)
		}
	})
}

func (m *alertMachine) RuleSetDatabaseMode(tc hegel.TestCase) {
	m.spy.setMode(hegel.Draw(tc, hegel.SampledFrom([]dbMode{dbHealthy, dbSavesFail, dbDeletesFail, dbWritesFail, dbOutcomeUnknown})))
}

func (m *alertMachine) RuleSetLettermintMode(tc hegel.TestCase) {
	m.lettermint.Reset()
	m.lettermintFails = false

	switch hegel.Draw(tc, hegel.SampledFrom([]string{"accept", "fail", "fail after sending", "conflict", "reject", "reject all"})) {
	case "accept":
	case "fail":
		// A wrong key, a missing feature, a 409 without a reason, a rate limit, or Lettermint's own trouble.
		m.lettermintFails = true
		m.lettermint.SetFailingWith(hegel.Draw(tc, hegel.SampledFrom([]int{401, 403, 409, 429, 500, 503})))
	case "fail after sending":
		m.lettermintFails = true
		m.lettermint.SetFailingAfterSending(true)
	case "conflict":
		// For a key that's busy, the monitor tries it again for a minute before moving on to the next key.
		reason := hegel.Draw(tc, hegel.SampledFrom([]string{"busy", "outcome unknown", "invalid"}))
		switch reason {
		case "busy":
			m.lettermintFails = true
			m.lettermint.SetConflicting("concurrent_idempotent_requests", false)
		case "outcome unknown":
			m.lettermint.SetConflicting("concurrent_idempotent_requests", true)
		case "invalid":
			m.lettermint.SetConflicting("invalid_idempotent_request", false)
		}
	case "reject":
		c := m.pick(tc, "")
		prefix := hegel.Draw(tc, hegel.SampledFrom([]string{"Down: ", "Up: "}))
		m.lettermint.SetRejecting(prefix + c.Name)
	case "reject all":
		m.lettermint.SetRejectingAll(true)
	}
}

func (m *alertMachine) RuleRestart(tc hegel.TestCase) {
	m.step(tc, false, false, func() {
		m.restart(tc)
	})
}

// restart the monitor on a new instance of the database. In the model, every change that wasn't saved is
// lost, every check has the status that was saved last, and every inbound check's clock restarts.
func (m *alertMachine) restart(tc hegel.TestCase) {
	m.spy.restart(m.backend.restart())
	m.instance++
	m.rejected = time.Time{}
	m.unsure = false
	m.forgetHeld()

	now := m.clock.Now()
	saved := m.spy.getSaved()
	for _, c := range m.checks {
		c.Status, c.Since = model.StatusUp, c.Created
		for _, a := range saved {
			if a.CheckID == c.ID {
				c.Status, c.Since = a.Status, a.Time
			}
		}
		for _, tr := range c.transitions {
			if !tr.lost && !m.isSaved(c, tr) {
				tc.Event("a change was lost in a restart")
				tr.lost = true
			}
		}
		c.lastCall = now
	}

	m.monitor = m.newMonitor()
	if err := m.monitor.Prepare(context.Background()); err != nil {
		tc.Errorf("error preparing monitor after restart: %v", err)
	}
}

// checkStatuses of the monitor against the model.
func (m *alertMachine) checkStatuses(tc hegel.TestCase) {
	got := map[model.ID]model.Check{}
	for _, c := range m.monitor.GetChecks() {
		got[c.ID] = c
	}

	live := m.live("")
	if len(got) != len(live) {
		tc.Errorf("expected %v checks, but the monitor has %v", len(live), len(got))
	}
	for _, c := range live {
		g, ok := got[c.ID]
		if !ok {
			tc.Errorf("check %v is missing from the monitor", c.ID)
		}
		if g.Status != c.Status || !g.Since.Equal(c.Since) {
			tc.Errorf("expected check %v to be %v since %v, but it's %v since %v", c.ID, c.Status, c.Since, g.Status, g.Since)
		}
		if g.Name != c.Name || g.URL != c.URL || g.Interval != c.Interval || g.Kind != c.Kind || !g.Created.Equal(c.Created) {
			tc.Errorf("expected check %+v, but the monitor has %+v", c.Check, g)
		}
	}
}

// checkSaved changes against the model: each check's saved changes are changes the model made, in the
// order it made them, alternating between down and up, and after a step that delivered, every change the
// model made is saved, unless saving fails, or it was lost.
func (m *alertMachine) checkSaved(tc hegel.TestCase, delivered bool) {
	saved := m.spy.getSaved()
	mode := m.spy.getMode()

	for _, c := range m.checks {
		next := 0
		last := model.StatusUp
		for _, a := range saved {
			if a.CheckID != c.ID {
				continue
			}
			if a.Status == last {
				tc.Errorf("check %v saved %v twice in a row", c.ID, a.Status)
			}
			last = a.Status

			found := false
			for ; next < len(c.transitions); next++ {
				tr := c.transitions[next]
				if tr.status == a.Status && tr.since.Equal(a.Time) {
					if a.CheckName != tr.name || a.CheckKind != c.Kind {
						tc.Errorf("expected the saved alert %+v to name %v check %v", a, c.Kind, tr.name)
					}
					found = true
					next++
					break
				}
			}
			if !found {
				tc.Errorf("saved change of check %v to %v since %v isn't one the model made, in order", c.ID, a.Status, a.Time)
			}
		}

		if !delivered || (mode != dbHealthy && mode != dbDeletesFail) || c.removed {
			continue
		}
		for _, tr := range c.transitions {
			if !tr.lost && !m.isSaved(c, tr) {
				tc.Errorf("change of check %v to %v since %v isn't saved, although saving works", c.ID, tr.status, tr.since)
			}
		}
	}
}

// checkDeliveries of alerts to Lettermint, since the last check: every alert that reaches Lettermint was
// saved, with the same content, and each check's alerts reach it in the order they were saved. An alert
// reaches it again only after it reached it with an error in the same instance, which Lettermint may
// answer for an email it sent, or after a restart, if it was never deleted.
func (m *alertMachine) checkDeliveries(tc hegel.TestCase) {
	saved := map[model.ID]model.Alert{}
	savedPerCheck := map[model.ID][]model.ID{}
	for _, a := range m.spy.getSaved() {
		saved[a.ID] = a
		savedPerCheck[a.CheckID] = append(savedPerCheck[a.CheckID], a.ID)
	}

	answered := m.lettermint.Answered()
	for _, e := range answered[m.answered:] {
		id, _, _ := alertOfKey(e.IdempotencyKey)
		a, ok := saved[id]
		if !ok {
			tc.Errorf("email %q reached Lettermint with key %q, which isn't one of a saved alert", e.Subject, e.IdempotencyKey)
		}

		subject := map[model.Status]string{model.StatusDown: "Down: ", model.StatusUp: "Up: "}[a.Status] + a.CheckName
		if e.Subject != subject || !strings.Contains(e.Text, "with ID "+string(a.CheckID)+".") ||
			!strings.Contains(e.Text, a.Time.UTC().Format("2006-01-02 15:04:05 MST")) {
			tc.Errorf("email %q with text %q doesn't match its alert %+v", e.Subject, e.Text, a)
		}

		if e.Rejected {
			tc.Event("an alert was rejected")
		}
		if e.Failed {
			tc.Event("an alert reached Lettermint, which answered with an error")
		}
		if e.IdempotencyKey != string(id) {
			tc.Event("an alert reached Lettermint under a new idempotency key")
		}
		if !m.rejected.IsZero() && !e.Rejected {
			tc.Event("an alert was sent after an alert was rejected")
		}
		if e.Rejected && (m.rejected.IsZero() || a.Time.Before(m.rejected)) {
			m.rejected = a.Time
		}

		if last, ok := m.lastAnswered[id]; ok && last == m.instance {
			tc.Errorf("alert %v of check %v reached Lettermint again after it was answered in the same instance", id, a.CheckID)
		}
		if last, ok := m.lastReached[id]; ok {
			if last == m.instance {
				tc.Event("an alert reached Lettermint twice in the same instance, after an error")
				ids := savedPerCheck[a.CheckID]
				for _, later := range ids[slices.Index(ids, id)+1:] {
					if last, ok := m.lastReached[later]; ok && last == m.instance {
						tc.Errorf("alert %v of check %v reached Lettermint again after its later alert %v in the same instance", id, a.CheckID, later)
					}
				}
			} else {
				tc.Event("an alert reached Lettermint again after a restart")
				if deleted, ok := m.spy.deletedInstance(id); ok && deleted < m.instance {
					tc.Errorf("alert %v of check %v reached Lettermint again after a restart, but was deleted before it", id, a.CheckID)
				}
			}
		} else {
			m.delivered[a.CheckID] = append(m.delivered[a.CheckID], id)
			ids := m.delivered[a.CheckID]
			if !slices.Equal(ids, savedPerCheck[a.CheckID][:min(len(ids), len(savedPerCheck[a.CheckID]))]) {
				tc.Errorf("alerts of check %v reached Lettermint in the order %v, but were saved in the order %v", a.CheckID, ids, savedPerCheck[a.CheckID])
			}
		}

		m.lastReached[id] = m.instance
		if !e.Failed {
			m.lastAnswered[id] = m.instance
		}
	}
	m.answered = len(answered)
}

// settle the machine: with the database and Lettermint working, a tick delivers every saved alert, or a
// few, an hour apart, if Lettermint has blocked idempotency keys, the database agrees with the monitor, and
// a restart and another tick send nothing and write nothing.
func (m *alertMachine) settle(ht *hegel.T) {
	m.spy.setMode(dbHealthy)
	m.lettermint.Reset()
	m.lettermintFails = false
	m.tickAfter(ht, time.Second)

	// The monitor waits at most an hour before it moves on to a new key, and tries up to 3 keys per delivery.
	for range len(m.lettermint.Keys()[m.keys:])/3 + 1 {
		if !m.pending() {
			break
		}
		m.tickAfter(ht, time.Hour)
	}

	for _, a := range m.spy.getSaved() {
		if _, ok := m.lastAnswered[a.ID]; !ok {
			ht.Fatalf("alert %+v was saved, but never reached Lettermint", a)
		}
	}

	alerts, err := m.spy.GetAlerts(context.Background())
	if err != nil {
		ht.Fatal(err)
	}
	if len(alerts) > 0 {
		ht.Fatalf("expected no alerts left in the database, but got %+v", alerts)
	}

	dbChecks, err := m.spy.GetChecks(context.Background())
	if err != nil {
		ht.Fatal(err)
	}
	for _, dbc := range dbChecks {
		for _, c := range m.monitor.GetChecks() {
			if c.ID == dbc.ID && (c.Status != dbc.Status || !c.Since.Equal(dbc.Since)) {
				ht.Fatalf("expected check %v in the database to be %v since %v like in the monitor, but it's %v since %v", c.ID, c.Status, c.Since, dbc.Status, dbc.Since)
			}
		}
	}

	answered := len(m.lettermint.Answered())
	m.RuleRestart(ht)
	m.clock.Advance(time.Second)
	m.startTick()
	m.step(ht, false, true, func() {
		if err := m.monitor.Tick(context.Background()); err != nil {
			ht.Fatal(err)
		}
	})
	m.endTick()
	if got := len(m.lettermint.Answered()); got != answered {
		ht.Fatalf("expected no emails after a restart and a tick, but got %v", got-answered)
	}
}

// tickAfter advancing the clock by the given duration.
func (m *alertMachine) tickAfter(tc hegel.TestCase, d time.Duration) {
	m.clock.Advance(d)
	m.tick(tc)
}
