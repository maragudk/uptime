// Package servicetest provides testing helpers for the service package.
package servicetest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"app/s4ql"
	"app/s4qltest"
	"app/service"
)

// Env of a [service.Monitor] under test, with a fake clock, a fake Lettermint, and a fake dead man's
// switch, on a database of its own. The monitor is prepared, so it's ready.
type Env struct {
	Clock          *Clock
	DB             *s4ql.Database
	DeadMansSwitch *Counter
	Lettermint     *Lettermint
	Monitor        *service.Monitor
}

// NewEnv for testing.
func NewEnv(t testing.TB) *Env {
	t.Helper()

	e := &Env{
		Clock:          NewClock(),
		DB:             s4qltest.NewDatabase(t),
		DeadMansSwitch: NewCounter(t, http.StatusOK),
		Lettermint:     NewLettermint(t),
	}
	e.Monitor = e.newMonitor(t)
	return e
}

// Restart the monitor: close its database instance, and prepare a new monitor on a new instance of the
// same database. The clock, the fake Lettermint, and the fake dead man's switch stay.
func (e *Env) Restart(t testing.TB) {
	t.Helper()

	e.DB = s4qltest.Restart(t, e.DB)
	e.Monitor = e.newMonitor(t)
}

func (e *Env) newMonitor(t testing.TB) *service.Monitor {
	t.Helper()

	m := NewMonitor(t, e.DB, e.Clock, e.Lettermint, e.DeadMansSwitch.URL)
	if err := m.Prepare(t.Context()); err != nil {
		t.Fatal("error preparing monitor:", err)
	}
	return m
}

// NewMonitor for testing, with a logger of its own, which isn't prepared.
func NewMonitor(t testing.TB, db *s4ql.Database, clock *Clock, lettermint *Lettermint, deadMansSwitchURL string) *service.Monitor {
	t.Helper()

	return service.NewMonitor(service.NewMonitorOptions{
		Clock:             clock,
		DB:                db,
		DeadMansSwitchURL: deadMansSwitchURL,
		Log:               NewLogger(t),
		Sender:            NewSender(t, lettermint),
	})
}

// PropertyCases to run in a property-based test whose default is n: n times the whole number in the
// environment variable PBT_FACTOR, if it's set, for longer runs.
func PropertyCases(t testing.TB, n int) int {
	t.Helper()

	v := os.Getenv("PBT_FACTOR")
	if v == "" {
		return n
	}
	factor, err := strconv.Atoi(v)
	if err != nil || factor < 1 {
		t.Fatal("PBT_FACTOR must be a whole number of at least 1, but is", v)
	}
	return n * factor
}

// NewLogger which logs through the given test.
func NewLogger(t testing.TB) *slog.Logger {
	return slog.New(slog.NewTextHandler(&testWriter{t: t}, nil))
}

// NewSender of alerts to the given fake Lettermint.
func NewSender(t testing.TB, lettermint *Lettermint) *service.Lettermint {
	t.Helper()

	sender, err := service.NewLettermint(service.NewLettermintOptions{
		BaseURL: lettermint.URL,
		From:    "uptime@example.com",
		Key:     "lm_test",
		To:      "me@example.com",
	})
	if err != nil {
		t.Fatal(err)
	}
	return sender
}

// testWriter logs through the test it belongs to, so the monitor says what it did under the test that
// ran it and stays quiet unless that test fails.
type testWriter struct {
	t testing.TB
}

func (t *testWriter) Write(p []byte) (n int, err error) {
	t.t.Log(string(p))
	return len(p), nil
}

// Clock which is fake: time moves only with [Clock.Advance], sleeping returns at once without moving
// it, and a timeout is done only when the clock is advanced to its deadline.
type Clock struct {
	mu        sync.Mutex
	now       time.Time
	sleeps    []time.Duration
	timeouts  []timeout
	durations []time.Duration
}

type timeout struct {
	deadline time.Time
	cancel   context.CancelFunc
}

// NewClock at 2026-12-16 12:00 UTC.
func NewClock() *Clock {
	return &Clock{now: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)}
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Sleep records the duration and returns at once, unless the context is done.
func (c *Clock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	c.mu.Unlock()
	return ctx.Err()
}

// Sleeps recorded so far.
func (c *Clock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

func (c *Clock) WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.timeouts = append(c.timeouts, timeout{deadline: c.now.Add(d), cancel: cancel})
	c.durations = append(c.durations, d)
	return ctx, cancel
}

// Timeouts given out so far, as their durations.
func (c *Clock) Timeouts() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.durations...)
}

// Advance the clock, ending the timeouts whose deadline it reaches.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)

	var remaining []timeout
	for _, t := range c.timeouts {
		if !t.deadline.After(c.now) {
			t.cancel()
			continue
		}
		remaining = append(remaining, t)
	}
	c.timeouts = remaining
}

// Counter is an HTTP server which records the methods of the requests it gets, and answers them with a
// status code.
type Counter struct {
	*httptest.Server
	mu         sync.Mutex
	requests   []string
	statusCode int
}

// NewCounter answering with the given status code. It's closed when the test ends.
func NewCounter(t testing.TB, statusCode int) *Counter {
	t.Helper()

	c := &Counter{statusCode: statusCode}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.requests = append(c.requests, r.Method)
		statusCode := c.statusCode
		c.mu.Unlock()
		w.WriteHeader(statusCode)
	}))
	t.Cleanup(c.Close)
	return c
}

// Requests the counter has got so far, as their methods.
func (c *Counter) Requests() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.requests...)
}

// SetStatusCode the counter answers with from now on.
func (c *Counter) SetStatusCode(statusCode int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.statusCode = statusCode
}

// Lettermint is a fake of Lettermint's send endpoint, which keeps the emails it accepts, those it
// rejects, and those it sends but answers with an error.
//
// Like Lettermint, it remembers every idempotency key it gets. It answers a send under a key it has
// blocked with 409 Conflict, see [Lettermint.SetFailingAfterSending], and so it does for every key it
// has seen before while it's conflicting, see [Lettermint.SetConflicting]. Unlike Lettermint, it keeps an
// email sent again under a key it accepted before as another email.
type Lettermint struct {
	*httptest.Server
	mu                  sync.Mutex
	answered            []Email
	attempts            int
	blocked             map[string]bool
	conflicting         string
	conflictingUnknown  bool
	failingAfterSending bool
	failingWith         int
	keys                []string
	rejecting           string
	rejectingAll        bool
	seen                map[string]bool
}

// Email answered by the fake [Lettermint], which accepted or rejected it, or sent it but failed.
type Email struct {
	From           string
	To             []string
	Subject        string
	Text           string
	IdempotencyKey string

	// Rejected is true for an email the fake answered with 422 Unprocessable Entity.
	Rejected bool

	// Failed is true for an email the fake sent, but answered with 500 Internal Server Error, see
	// [Lettermint.SetFailingAfterSending].
	Failed bool
}

// NewLettermint fake. It's closed when the test ends.
func NewLettermint(t testing.TB) *Lettermint {
	t.Helper()

	l := &Lettermint{blocked: map[string]bool{}, seen: map[string]bool{}}
	l.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		defer l.mu.Unlock()

		l.attempts++

		if r.Method != http.MethodPost || r.URL.Path != "/send" {
			http.Error(w, `{"message":"unexpected request"}`, http.StatusBadRequest)
			return
		}

		if r.Header.Get("x-lettermint-token") != "lm_test" {
			http.Error(w, `{"message":"Unauthenticated."}`, http.StatusUnauthorized)
			return
		}

		key := r.Header.Get("Idempotency-Key")
		seen := l.seen[key]
		if key != "" && !seen {
			l.seen[key] = true
			l.keys = append(l.keys, key)
		}

		if l.failingWith != 0 {
			http.Error(w, `{"message":"oh no"}`, l.failingWith)
			return
		}

		switch {
		case l.blocked[key]:
			writeConflict(w, "concurrent_idempotent_requests", true)
			return
		case seen && l.conflicting != "":
			writeConflict(w, l.conflicting, l.conflictingUnknown)
			return
		}

		var e Email
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			http.Error(w, `{"message":"invalid JSON"}`, http.StatusBadRequest)
			return
		}

		e.IdempotencyKey = key

		if l.failingAfterSending {
			e.Failed = true
			l.answered = append(l.answered, e)
			if key != "" {
				l.blocked[key] = true
			}
			http.Error(w, `{"message":"Server Error"}`, http.StatusInternalServerError)
			return
		}

		if l.rejectingAll || (l.rejecting != "" && e.Subject == l.rejecting) {
			e.Rejected = true
			l.answered = append(l.answered, e)
			http.Error(w, `{"message":"The subject is invalid.","errors":{"subject":["The subject is invalid."]}}`, http.StatusUnprocessableEntity)
			return
		}
		l.answered = append(l.answered, e)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"message_id":"msg_123","status":"pending"}`))
	}))
	t.Cleanup(l.Close)
	return l
}

// Emails accepted so far, and sent but answered with an error.
func (l *Lettermint) Emails() []Email {
	l.mu.Lock()
	defer l.mu.Unlock()

	var emails []Email
	for _, e := range l.answered {
		if !e.Rejected {
			emails = append(emails, e)
		}
	}
	return emails
}

// Answered emails so far, accepted, rejected, or sent but failed, in the order they arrived.
func (l *Lettermint) Answered() []Email {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Email(nil), l.answered...)
}

// Attempts to send an email so far, accepted or not.
func (l *Lettermint) Attempts() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.attempts
}

// SetRejecting so the fake answers every send of an email with the given subject with 422 Unprocessable
// Entity, as Lettermint does for an email it will never accept. The empty subject stops it.
func (l *Lettermint) SetRejecting(subject string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rejecting = subject
}

// SetRejectingAll so the fake answers every send with 422 Unprocessable Entity, like Lettermint does for
// every email of a misconfigured sender, or stops doing so.
func (l *Lettermint) SetRejectingAll(rejecting bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rejectingAll = rejecting
}

// SetFailing so the fake answers every send with 500 Internal Server Error, or stops doing so.
func (l *Lettermint) SetFailing(failing bool) {
	if failing {
		l.SetFailingWith(http.StatusInternalServerError)
		return
	}
	l.SetFailingWith(0)
}

// SetFailingWith so the fake answers every send with the given status code, without keeping the email.
// Zero stops it.
func (l *Lettermint) SetFailingWith(statusCode int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failingWith = statusCode
}

// SetConflicting so the fake answers every send under an idempotency key it has seen before with 409
// Conflict, with the given reason, and saying whether the outcome of the earlier request is unknown. The
// empty reason stops it.
func (l *Lettermint) SetConflicting(reason string, outcomeUnknown bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conflicting = reason
	l.conflictingUnknown = outcomeUnknown
}

// SetFailingAfterSending so the fake sends every email, but answers with 500 Internal Server Error, and
// blocks its idempotency key, as Lettermint does when it can't tell whether it sent the email. It answers
// every later send under a blocked key with 409 Conflict, even after it stops failing.
func (l *Lettermint) SetFailingAfterSending(failing bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failingAfterSending = failing
}

// Reset the fake, so it takes every email, except under the idempotency keys it has blocked, which it
// remembers like the keys it has seen.
func (l *Lettermint) Reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conflicting = ""
	l.conflictingUnknown = false
	l.failingAfterSending = false
	l.failingWith = 0
	l.rejecting = ""
	l.rejectingAll = false
}

// Keys the fake has seen so far, in the order it first saw them.
func (l *Lettermint) Keys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.keys...)
}

// writeConflict answers with 409 Conflict for an idempotency key, like Lettermint does.
func writeConflict(w http.ResponseWriter, reason string, outcomeUnknown bool) {
	body, _ := json.Marshal(map[string]any{
		"message": "Idempotency conflict.",
		"error": map[string]any{
			"code":    "IDEMPOTENCY_CONFLICT",
			"message": "Idempotency conflict.",
			"details": map[string]any{
				"reason":          reason,
				"outcome_unknown": outcomeUnknown,
			},
		},
	})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	_, _ = w.Write(body)
}
