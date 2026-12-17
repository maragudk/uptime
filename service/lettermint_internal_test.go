package service

import (
	"testing"

	"github.com/lettermint/lettermint-go"
	"go.opentelemetry.io/otel/trace/noop"
	"maragu.dev/errors"
	"maragu.dev/is"
)

func TestIdempotencyConflict(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		expected   error
	}{
		{
			name:       "should be busy for a key Lettermint is still processing",
			statusCode: 409,
			body:       `{"error":{"code":"IDEMPOTENCY_CONFLICT","details":{"reason":"concurrent_idempotent_requests","outcome_unknown":false}}}`,
			expected:   errKeyBusy,
		},
		{
			name:       "should be unusable for a key whose earlier request may have sent the email",
			statusCode: 409,
			body:       `{"error":{"code":"IDEMPOTENCY_CONFLICT","details":{"reason":"concurrent_idempotent_requests","outcome_unknown":true}}}`,
			expected:   errKeyUnusable,
		},
		{
			name:       "should be unusable for a key that came with another email",
			statusCode: 409,
			body:       `{"error":{"code":"IDEMPOTENCY_CONFLICT","details":{"reason":"invalid_idempotent_request","outcome_unknown":false}}}`,
			expected:   errKeyUnusable,
		},
		{
			name:       "should be unusable for a 409 without details",
			statusCode: 409,
			body:       `{"message":"Conflict"}`,
			expected:   errKeyUnusable,
		},
		{
			name:       "should be unusable for a 409 that isn't JSON",
			statusCode: 409,
			body:       `<h1>Conflict</h1>`,
			expected:   errKeyUnusable,
		},
		{
			name:       "should be unusable for a 409 whose details decode only partly",
			statusCode: 409,
			body:       `{"error":{"details":{"reason":"concurrent_idempotent_requests","outcome_unknown":"true"}}}`,
			expected:   errKeyUnusable,
		},
		{
			name:       "should be nil for an error that isn't a 409",
			statusCode: 500,
			body:       `{"error":{"details":{"reason":"concurrent_idempotent_requests","outcome_unknown":false}}}`,
			expected:   nil,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := errors.Wrap(&lettermint.APIError{StatusCode: test.statusCode, ResponseBody: test.body}, "oh no")

			_, span := noop.NewTracerProvider().Tracer("").Start(t.Context(), "")
			is.Equal(t, test.expected, idempotencyConflict(span, err))
		})
	}
}
