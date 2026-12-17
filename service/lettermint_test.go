package service_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"maragu.dev/glue/oteltest"
	"maragu.dev/is"

	"app/model"
	"app/service"
	"app/servicetest"
)

// TestLettermint_SendAlert doesn't run in parallel, since it records the spans of the global tracer
// provider.
func TestLettermint_SendAlert(t *testing.T) {
	alert := model.Alert{
		ID:        "a_123",
		CheckID:   "c_123",
		CheckKind: model.KindInbound,
		CheckName: "Backup",
		Status:    model.StatusDown,
		Time:      time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC),
	}

	t.Run("records a rejected alert as an error on its span", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		lettermint := servicetest.NewLettermint(t)
		lettermint.SetRejecting("Down: Backup")

		err := servicetest.NewSender(t, lettermint).SendAlert(t.Context(), alert)
		is.True(t, err != nil, "expected an error")

		spans := rootSpans(sr, "lettermint.send")
		is.Equal(t, 1, len(spans))
		is.Equal(t, codes.Error, spans[0].Status().Code)
		is.Equal(t, "alert rejected", spans[0].Status().Description)
		attrs := spans[0].Attributes()
		is.True(t, oteltest.HasAttribute(attrs, attribute.String("uptime.alert.id", "a_123")))
		is.True(t, oteltest.HasAttribute(attrs, attribute.Bool("uptime.alert.rejected", true)))
		is.Equal(t, 1, len(spans[0].Events()), "recorded errors")
	})

	t.Run("records an alert Lettermint answers with 400 Bad Request as rejected", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		lettermint := servicetest.NewLettermint(t)
		lettermint.SetFailingWith(http.StatusBadRequest)

		err := servicetest.NewSender(t, lettermint).SendAlert(t.Context(), alert)
		is.True(t, err != nil, "expected an error")

		spans := rootSpans(sr, "lettermint.send")
		is.Equal(t, 1, len(spans))
		is.Equal(t, "alert rejected", spans[0].Status().Description)
		is.True(t, oteltest.HasAttribute(spans[0].Attributes(), attribute.Bool("uptime.alert.rejected", true)))
	})

	// Lettermint answers a missing or wrong key with 401, a feature the account doesn't have with 403, an
	// idempotency key it's still processing, or can't tell whether it sent, with 409, too many sends with
	// 429, and its own trouble with 5xx. None of them is about the alert itself, so it may be sent later.
	for _, statusCode := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict, http.StatusTooManyRequests, http.StatusBadGateway} {
		t.Run("records an alert Lettermint answers with "+fmt.Sprint(statusCode)+" as failed, but not rejected", func(t *testing.T) {
			sr := oteltest.NewSpanRecorder(t)
			lettermint := servicetest.NewLettermint(t)
			lettermint.SetFailingWith(statusCode)

			err := servicetest.NewSender(t, lettermint).SendAlert(t.Context(), alert)
			is.True(t, err != nil, "expected an error")

			spans := rootSpans(sr, "lettermint.send")
			is.Equal(t, 1, len(spans))
			is.Equal(t, "send failed", spans[0].Status().Description)
			is.True(t, !oteltest.HasAttributeKey(spans[0].Attributes(), "uptime.alert.rejected"))
		})
	}

	t.Run("records an alert sent with a wrong key as failed, but not rejected", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		lettermint := servicetest.NewLettermint(t)
		sender, err := service.NewLettermint(service.NewLettermintOptions{
			BaseURL: lettermint.URL,
			From:    "uptime@example.com",
			Key:     "lm_wrong",
			To:      "me@example.com",
		})
		is.NotError(t, err)

		err = sender.SendAlert(t.Context(), alert)
		is.True(t, err != nil, "expected an error")

		spans := rootSpans(sr, "lettermint.send")
		is.Equal(t, 1, len(spans))
		is.Equal(t, "send failed", spans[0].Status().Description)
		is.True(t, !oteltest.HasAttributeKey(spans[0].Attributes(), "uptime.alert.rejected"))
	})

	t.Run("records an alert that fails to send, but isn't rejected, as an error on its span", func(t *testing.T) {
		sr := oteltest.NewSpanRecorder(t)
		lettermint := servicetest.NewLettermint(t)
		lettermint.SetFailing(true)

		err := servicetest.NewSender(t, lettermint).SendAlert(t.Context(), alert)
		is.True(t, err != nil, "expected an error")

		spans := rootSpans(sr, "lettermint.send")
		is.Equal(t, 1, len(spans))
		is.Equal(t, codes.Error, spans[0].Status().Code)
		is.Equal(t, "send failed", spans[0].Status().Description)
		is.True(t, !oteltest.HasAttributeKey(spans[0].Attributes(), "uptime.alert.rejected"))
	})
}
