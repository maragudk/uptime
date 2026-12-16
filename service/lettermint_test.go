package service_test

import (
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
		// The fake answers a request with the wrong key with 400 Bad Request.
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
		is.Equal(t, "alert rejected", spans[0].Status().Description)
		is.True(t, oteltest.HasAttribute(spans[0].Attributes(), attribute.Bool("uptime.alert.rejected", true)))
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
