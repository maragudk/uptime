package service

import (
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"maragu.dev/errors"

	"app/model"
)

// runOutboundCheck by calling its URL, and changing its status if the result differs from it.
// The run is a root span, with the calls, and the saving and sending of a change, as its children.
func (m *Monitor) runOutboundCheck(ctx context.Context, c model.Check) {
	ctx, span := m.tracer.Start(ctx, "uptime.outbound_check", trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("uptime.check.id", string(c.ID)),
		attribute.String("uptime.check.name", c.Name),
		attribute.String("uptime.check.url", c.URL),
	))
	defer span.End()

	statusCode, attempts, err := m.callWithRetries(ctx, c.URL)

	span.SetAttributes(attribute.Int("uptime.check.attempts", attempts))
	if statusCode > 0 {
		span.SetAttributes(attribute.Int("uptime.check.status_code", statusCode))
	}

	// A call that failed because of a shutdown says nothing about the check.
	if ctx.Err() != nil {
		span.SetAttributes(attribute.Bool("uptime.check.state_changed", false))
		return
	}

	status := model.StatusUp
	if err != nil {
		status = model.StatusDown
		span.SetAttributes(attribute.String("uptime.check.error", err.Error()))
	}
	span.SetAttributes(attribute.String("uptime.check.result", string(status)))

	m.mu.Lock()
	// The check may have been removed or changed during the call, which makes the result stale.
	st, ok := m.checks[c.ID]
	changed := ok && st.URL == c.URL && st.Status != status
	if changed {
		m.changeLocked(ctx, st, status, m.clock.Now())
	}
	m.mu.Unlock()

	span.SetAttributes(attribute.Bool("uptime.check.state_changed", changed))
	if changed {
		m.tryDeliver(ctx)
	}
}

// callWithRetries of the URL, up to 3 attempts in all, with exponential backoff and jitter between
// them. It returns the status code of the last response, if any, the number of attempts, and the error
// of the last attempt, which is nil if an attempt succeeded.
// The attempts take at most 10 seconds each, and the pauses between them at most 3 seconds in all, so
// a call is done well within the minute.
func (m *Monitor) callWithRetries(ctx context.Context, u string) (statusCode, attempts int, err error) {
	backoff := time.Second

	for attempts = 1; ; attempts++ {
		statusCode, err = m.call(ctx, u)
		if err == nil || attempts == 3 {
			return statusCode, attempts, err
		}

		// Equal jitter: half the backoff, and a random part of the other half.
		pause := backoff/2 + rand.N(backoff/2+1)
		if err := m.clock.Sleep(ctx, pause); err != nil {
			return statusCode, attempts, err
		}
		backoff *= 2
	}
}

// call the URL with a GET request, following redirects, which succeeds if the final response is 2xx
// within 10 seconds. It returns the final status code, if any.
func (m *Monitor) call(ctx context.Context, u string) (int, error) {
	ctx, cancel := m.clock.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return 0, errors.Wrap(err, "error creating request")
	}
	req.Header.Set("User-Agent", "uptime (+https://github.com/maragudk/uptime)")

	res, err := m.client.Do(req)
	if err != nil {
		// The error of the request itself, without the URL, which can hold a secret.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return 0, errors.Wrap(err, "error making request")
	}
	defer func() {
		_ = res.Body.Close()
	}()

	// Reading the body within the same time limit catches a target that hangs after its headers.
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return res.StatusCode, errors.Wrap(err, "error reading response body")
	}

	if res.StatusCode < 200 || res.StatusCode > 299 {
		return res.StatusCode, errors.Newf("got status code %v", res.StatusCode)
	}

	return res.StatusCode, nil
}

// callDeadMansSwitch once, so an external monitor hears that uptime is running, unless there's a reason it's
// paused, so the external monitor hears that alerts don't go out. The call, or not calling, is a root span.
func (m *Monitor) callDeadMansSwitch(ctx context.Context, pauseReason string) {
	ctx, span := m.tracer.Start(ctx, "uptime.dead_mans_switch", trace.WithNewRoot())
	defer span.End()

	span.SetAttributes(attribute.Bool("uptime.dead_mans_switch.paused", pauseReason != ""))
	if pauseReason != "" {
		m.log.Error("Not calling dead man's switch", "reason", pauseReason)
		span.SetAttributes(attribute.String("uptime.dead_mans_switch.pause_reason", pauseReason))
		span.SetStatus(codes.Error, "paused: "+pauseReason)
		return
	}

	statusCode, err := m.call(ctx, m.deadMansSwitchURL)
	if statusCode > 0 {
		span.SetAttributes(attribute.Int("uptime.dead_mans_switch.status_code", statusCode))
	}
	if err != nil {
		m.log.Error("Error calling dead man's switch", "error", err)
		span.RecordError(err)
		span.SetStatus(codes.Error, "call failed")
	}
}
