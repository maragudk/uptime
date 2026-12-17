package http_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"maragu.dev/glue/oteltest"
	"maragu.dev/is"

	apphttp "app/http"
	"app/model"
	"app/s4ql"
	"app/s4qltest"
	"app/service"
	"app/servicetest"
)

func TestInbound(t *testing.T) {
	t.Parallel()

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		t.Run("answers 200 to a "+method+" for a known inbound check, and 404 for an unknown one or an outbound one", func(t *testing.T) {
			t.Parallel()

			e := servicetest.NewEnv(t)
			s := newServer(t, e)
			inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
			is.NotError(t, err)
			outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
			is.NotError(t, err)

			res := call(t, method, s.URL+"/inbound/"+string(inbound.ID))
			is.Equal(t, http.StatusOK, res.StatusCode)
			body, err := io.ReadAll(res.Body)
			is.NotError(t, err)
			is.Equal(t, "OK\n", string(body))

			is.Equal(t, http.StatusNotFound, call(t, method, s.URL+"/inbound/c_nope").StatusCode)
			is.Equal(t, http.StatusNotFound, call(t, method, s.URL+"/inbound/"+string(outbound.ID)).StatusCode)
		})

		t.Run("recovers a down inbound check on a "+method+" and sends one recovery email", func(t *testing.T) {
			t.Parallel()

			e := servicetest.NewEnv(t)
			s := newServer(t, e)
			c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
			is.NotError(t, err)
			e.Clock.Advance(time.Hour)
			is.NotError(t, e.Monitor.Tick(t.Context()))
			is.Equal(t, model.StatusDown, e.Monitor.GetChecks()[0].Status)
			is.Equal(t, 1, len(e.Lettermint.Emails()))

			is.Equal(t, http.StatusOK, call(t, method, s.URL+"/inbound/"+string(c.ID)).StatusCode)
			is.Equal(t, http.StatusOK, call(t, method, s.URL+"/inbound/"+string(c.ID)).StatusCode)

			is.Equal(t, model.StatusUp, e.Monitor.GetChecks()[0].Status)
			emails := e.Lettermint.Emails()
			is.Equal(t, 2, len(emails))
			is.Equal(t, "Up: Backup", emails[1].Subject)
		})
	}

	t.Run("answers 200 to a HEAD for a known inbound check, counting it as a call, and 404 for an unknown one", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		s := newServer(t, e)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)
		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		is.Equal(t, http.StatusOK, call(t, http.MethodHead, s.URL+"/inbound/"+string(c.ID)).StatusCode)
		is.Equal(t, http.StatusNotFound, call(t, http.MethodHead, s.URL+"/inbound/c_nope").StatusCode)

		is.Equal(t, model.StatusUp, e.Monitor.GetChecks()[0].Status)
	})

	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions} {
		t.Run("answers 405 to "+method+" requests and doesn't count them as calls", func(t *testing.T) {
			t.Parallel()

			e := servicetest.NewEnv(t)
			s := newServer(t, e)
			c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
			is.NotError(t, err)
			e.Clock.Advance(time.Hour)
			is.NotError(t, e.Monitor.Tick(t.Context()))

			res := call(t, method, s.URL+"/inbound/"+string(c.ID))
			is.Equal(t, http.StatusMethodNotAllowed, res.StatusCode)
			is.Equal(t, "GET, HEAD, POST", res.Header.Get("Allow"))

			is.Equal(t, model.StatusDown, e.Monitor.GetChecks()[0].Status)
		})
	}
}

// TestInbound_spans doesn't run in parallel, since it records the spans of the global tracer provider.
func TestInbound_spans(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		t.Run("records one root span per "+method+" inbound call, also when the caller sends trace context", func(t *testing.T) {
			sr := oteltest.NewSpanRecorder(t)
			oteltest.UsePropagators(t, propagation.TraceContext{})
			e := servicetest.NewEnv(t)
			s := newServer(t, e)
			c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
			is.NotError(t, err)

			e.Clock.Advance(time.Hour)
			is.NotError(t, e.Monitor.Tick(t.Context()))
			is.Equal(t, model.StatusDown, e.Monitor.GetChecks()[0].Status)

			is.Equal(t, http.StatusOK, call(t, method, s.URL+"/inbound/"+string(c.ID)).StatusCode)

			req, err := http.NewRequestWithContext(t.Context(), method, s.URL+"/inbound/"+string(c.ID), nil)
			is.NotError(t, err)
			req.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
			res, err := http.DefaultClient.Do(req)
			is.NotError(t, err)
			_ = res.Body.Close()
			is.Equal(t, http.StatusOK, res.StatusCode)

			var spans []sdktrace.ReadOnlySpan
			for _, span := range sr.Ended() {
				if span.Name() == method+" /inbound/{id}" {
					spans = append(spans, span)
				}
			}
			is.Equal(t, 2, len(spans))

			for i, span := range spans {
				is.True(t, !span.Parent().IsValid(), "expected a root span")
				attrs := span.Attributes()
				is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.id", string(c.ID))))
				is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.check.name", "Backup")))
				is.True(t, oteltest.HasAttribute(attrs, attribute.Bool("uptime.check.state_changed", i == 0)))
			}

			is.Equal(t, 1, len(spans[1].Links()))
		})
	}
}

// FuzzInbound sends any request to the server, which has an inbound and an outbound check, and expects
// no 5xx status. A GET, HEAD, or POST to the inbound check's URL gets a 200, and nothing else under
// /inbound/ does.
// Nothing but MCP requests writes to the database or changes the checks.
//
// In targets, {inbound} and {outbound} stand for the checks' IDs, which differ in every process.
func FuzzInbound(f *testing.F) {
	m, db := newFuzzMonitor(f)
	inbound, err := m.AddInboundCheck(f.Context(), "Backup", time.Hour)
	is.NotError(f, err)
	outbound, err := m.AddOutboundCheck(f.Context(), "https://example.com")
	is.NotError(f, err)
	h := apphttp.NewServer(apphttp.NewServerOptions{Monitor: m}).Handler()
	checks := m.GetChecks()
	commits := s4qltest.CountCommits(f, db)
	ids := strings.NewReplacer("{inbound}", string(inbound.ID), "{outbound}", string(outbound.ID))

	for _, seed := range []struct{ method, target string }{
		{"POST", "/inbound/{inbound}"},
		{"POST", "/inbound/{outbound}"},
		{"GET", "/inbound/{inbound}"},
		{"HEAD", "/inbound/{inbound}"},
		{"GET", "/inbound/{outbound}"},
		{"GET", "/inbound/c_nope"},
		{"GET", "/inbound/{inbound}/"},
		{"PUT", "/inbound/{inbound}"},
		{"POST", "/inbound/c_nope"},
		{"POST", "/inbound/"},
		{"POST", "/inbound/{inbound}/"},
		{"POST", "/inbound/../inbound/{inbound}"},
		{"POST", "/inbound/%00"},
		{"POST", "/inbound/" + strings.Repeat("c", 10000)},
		{"PUT", "/"},
		{"DELETE", "/mcp"},
		{"POST", "http://example.com/inbound/{inbound}"},
		{"OPTIONS", "*"},
	} {
		f.Add(seed.method, seed.target, []byte("hi"))
	}

	f.Fuzz(func(t *testing.T, method, target string, body []byte) {
		target = ids.Replace(target)
		raw := method + " " + target + " HTTP/1.1\r\nHost: uptime.example.com\r\nContent-Length: " + fmt.Sprint(len(body)) + "\r\n\r\n" + string(body)
		req, err := http.ReadRequest(bufio.NewReader(strings.NewReader(raw)))
		if err != nil {
			// Not a request that could reach the server
			return
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req = req.WithContext(ctx)
		w := httptest.NewRecorder()

		h.ServeHTTP(w, req)

		is.True(t, w.Code < 500, "got status", w.Code, "for", raw)
		toInbound := (req.Method == http.MethodGet || req.Method == http.MethodHead || req.Method == http.MethodPost) &&
			req.URL.Path == "/inbound/"+string(inbound.ID)
		if toInbound {
			is.Equal(t, http.StatusOK, w.Code, "status for", raw)
		}
		if strings.HasPrefix(req.URL.Path, "/inbound/") && !toInbound {
			is.True(t, w.Code != http.StatusOK, "got 200 for", raw)
		}
		if strings.HasPrefix(req.URL.Path, "/mcp") {
			return
		}
		is.Equal(t, commits, s4qltest.CountCommits(t, db), "commits after", raw)
		is.EqualSlice(t, checks, m.GetChecks())
	})
}

// newFuzzMonitor for a fuzz test, prepared, on a new database. Its log is discarded, since a fuzz test
// can't log through the [testing.F] while fuzzing.
func newFuzzMonitor(f *testing.F) (*service.Monitor, *s4ql.Database) {
	f.Helper()

	db := s4qltest.NewDatabase(f)
	m := service.NewMonitor(service.NewMonitorOptions{
		Clock:             servicetest.NewClock(),
		DB:                db,
		DeadMansSwitchURL: servicetest.NewCounter(f, http.StatusOK).URL,
		Log:               slog.New(slog.DiscardHandler),
		Sender:            servicetest.NewSender(f, servicetest.NewLettermint(f)),
	})
	is.NotError(f, m.Prepare(f.Context()))
	return m, db
}
