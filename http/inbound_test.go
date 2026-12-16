package http_test

import (
	"io"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"maragu.dev/glue/oteltest"
	"maragu.dev/is"

	"app/model"
	"app/servicetest"
)

func TestInbound(t *testing.T) {
	t.Parallel()

	t.Run("answers 200 to a POST for a known inbound check, and 404 for an unknown one or an outbound one", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		s := newServer(t, e)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)

		res := post(t, s.URL+"/inbound/"+string(inbound.ID))
		is.Equal(t, http.StatusOK, res.StatusCode)
		body, err := io.ReadAll(res.Body)
		is.NotError(t, err)
		is.Equal(t, "OK\n", string(body))

		is.Equal(t, http.StatusNotFound, post(t, s.URL+"/inbound/c_nope").StatusCode)
		is.Equal(t, http.StatusNotFound, post(t, s.URL+"/inbound/"+string(outbound.ID)).StatusCode)
	})

	t.Run("answers 405 to a GET", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		s := newServer(t, e)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)

		res, err := http.Get(s.URL + "/inbound/" + string(inbound.ID))
		is.NotError(t, err)
		_ = res.Body.Close()
		is.Equal(t, http.StatusMethodNotAllowed, res.StatusCode)
	})
}

// TestInbound_spans doesn't run in parallel, since it records the spans of the global tracer provider.
func TestInbound_spans(t *testing.T) {
	t.Run("records one root span per inbound call, also when the caller sends trace context", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		oteltest.UsePropagators(t, propagation.TraceContext{})
		e := servicetest.NewEnv(t)
		s := newServer(t, e)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", 10*time.Minute)
		is.NotError(t, err)

		e.Clock.Advance(time.Hour)
		is.NotError(t, e.Monitor.Tick(t.Context()))
		is.Equal(t, model.StatusDown, e.Monitor.GetChecks()[0].Status)

		is.Equal(t, http.StatusOK, post(t, s.URL+"/inbound/"+string(c.ID)).StatusCode)

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL+"/inbound/"+string(c.ID), nil)
		is.NotError(t, err)
		req.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
		res, err := http.DefaultClient.Do(req)
		is.NotError(t, err)
		_ = res.Body.Close()
		is.Equal(t, http.StatusOK, res.StatusCode)

		var spans []sdktrace.ReadOnlySpan
		for _, span := range sr.Ended() {
			if span.Name() == "POST /inbound/{id}" {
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
