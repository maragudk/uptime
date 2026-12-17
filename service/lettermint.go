package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/lettermint/lettermint-go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"maragu.dev/errors"

	"app/model"
)

// Lettermint sends alerts by email through Lettermint.
type Lettermint struct {
	client *lettermint.Client
	from   string
	to     string
	tracer trace.Tracer
}

// NewLettermintOptions for [NewLettermint].
// Key is a Lettermint project API token, and BaseURL defaults to Lettermint's API.
type NewLettermintOptions struct {
	BaseURL string
	From    string
	Key     string
	To      string
}

// NewLettermint sender, which fails on an empty key.
func NewLettermint(opts NewLettermintOptions) (*Lettermint, error) {
	clientOpts := []lettermint.Option{
		lettermint.WithHTTPClient(&http.Client{
			// A redirect is not followed, because following it would hand the token to whatever host it names.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Timeout:   10 * time.Second,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		}),
	}
	if opts.BaseURL != "" {
		clientOpts = append(clientOpts, lettermint.WithBaseURL(opts.BaseURL))
	}

	client, err := lettermint.New(opts.Key, clientOpts...)
	if err != nil {
		return nil, errors.Wrap(err, "error creating lettermint client")
	}

	return &Lettermint{
		client: client,
		from:   opts.From,
		to:     opts.To,
		tracer: otel.Tracer("app/service"),
	}, nil
}

// SendAlert by email, under the given idempotency key, so Lettermint sends it only once within a day,
// however many times it's sent under that key. An alert Lettermint will never accept gives an error that
// matches [errAlertRejected]. A key Lettermint is still processing an earlier request with gives one that
// matches [errKeyBusy], and a key it won't send this email under gives one that matches [errKeyUnusable].
func (l *Lettermint) SendAlert(ctx context.Context, a model.Alert, idempotencyKey string) error {
	ctx, span := l.tracer.Start(ctx, "lettermint.send", trace.WithAttributes(
		attribute.String("lettermint.idempotency_key", idempotencyKey),
		attribute.String("uptime.alert.id", string(a.ID)),
		attribute.String("uptime.alert.status", string(a.Status)),
		attribute.String("uptime.check.id", string(a.CheckID)),
	))
	defer span.End()

	subject, text := composeAlert(a)
	res, err := l.client.Email(ctx).
		From(l.from).
		To(l.to).
		Subject(subject).
		Text(text).
		IdempotencyKey(idempotencyKey).
		Send()
	if err != nil {
		span.RecordError(err)
		// Lettermint answers a request it will never accept with 400 or 422. Anything else may pass later: 401
		// and 403 are about the account, 429 is about the rate of sends, 5xx about Lettermint, and 409 about the
		// idempotency key, see [idempotencyConflict].
		if errors.Is(err, lettermint.ErrInvalidRequest) || errors.Is(err, lettermint.ErrValidation) {
			span.SetAttributes(attribute.Bool("uptime.alert.rejected", true))
			span.SetStatus(codes.Error, "alert rejected")
			return errors.Join(errAlertRejected, err)
		}
		span.SetStatus(codes.Error, "send failed")
		if keyErr := idempotencyConflict(span, err); keyErr != nil {
			return errors.Join(keyErr, err)
		}
		return errors.Wrap(err, "error sending alert email")
	}

	span.SetAttributes(attribute.String("lettermint.message_id", res.MessageID))
	return nil
}

// idempotencyConflict returns [errKeyBusy] or [errKeyUnusable] for an error that is Lettermint's 409
// Conflict about an idempotency key, recording its reason on the span, and nil for any other error.
//
// Lettermint answers 409 with the reason concurrent_idempotent_requests while it's still processing an
// earlier request with the key, which ends shortly, so the key is busy. With the same reason and
// outcome_unknown, an earlier request with the key failed after its email may have been sent, and with the
// reason invalid_idempotent_request, the key came with another email before, which happens when the sender
// or recipient changed. Both block the key until it expires a day after its first use, so it's unusable,
// and so is a key of any other 409.
func idempotencyConflict(span trace.Span, err error) error {
	var apiErr *lettermint.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		return nil
	}

	var body struct {
		Error struct {
			Details struct {
				Reason         string `json:"reason"`
				OutcomeUnknown bool   `json:"outcome_unknown"`
			} `json:"details"`
		} `json:"error"`
	}
	// A body that isn't Lettermint's error leaves the details empty, so the key counts as unusable.
	_ = json.Unmarshal([]byte(apiErr.ResponseBody), &body)

	details := body.Error.Details
	span.SetAttributes(
		attribute.String("lettermint.conflict.reason", details.Reason),
		attribute.Bool("lettermint.conflict.outcome_unknown", details.OutcomeUnknown),
	)
	if details.Reason == "concurrent_idempotent_requests" && !details.OutcomeUnknown {
		return errKeyBusy
	}
	return errKeyUnusable
}

// composeAlert into an email subject and plain text body.
func composeAlert(a model.Alert) (subject, text string) {
	state := "down"
	subject = "Down: " + a.CheckName
	if a.Status == model.StatusUp {
		state = "up again"
		subject = "Up: " + a.CheckName
	}

	text = fmt.Sprintf("%v is %v, since %v.\n\nIt's the %v check with ID %v.\n",
		a.CheckName, state, a.Time.UTC().Format("2006-01-02 15:04:05 MST"), a.CheckKind, a.CheckID)
	return subject, text
}
