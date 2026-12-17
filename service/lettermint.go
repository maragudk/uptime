package service

import (
	"context"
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

// SendAlert by email. The alert's ID is the idempotency key, so Lettermint sends an alert only once
// within a day, however many times it's sent. An alert Lettermint will never accept gives an error that
// matches [errAlertRejected].
func (l *Lettermint) SendAlert(ctx context.Context, a model.Alert) error {
	ctx, span := l.tracer.Start(ctx, "lettermint.send", trace.WithAttributes(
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
		IdempotencyKey(string(a.ID)).
		Send()
	if err != nil {
		span.RecordError(err)
		// Lettermint answers a request it will never accept with 400 or 422. Anything else may pass later: 401
		// and 403 are about the account, 429 is about the rate of sends, 5xx about Lettermint, and 409 about an
		// earlier request with the same idempotency key, which Lettermint is still processing, which had
		// another sender or recipient, or whose outcome it can't tell, until the key expires a day after.
		if errors.Is(err, lettermint.ErrInvalidRequest) || errors.Is(err, lettermint.ErrValidation) {
			span.SetAttributes(attribute.Bool("uptime.alert.rejected", true))
			span.SetStatus(codes.Error, "alert rejected")
			return errors.Join(errAlertRejected, err)
		}
		span.SetStatus(codes.Error, "send failed")
		return errors.Wrap(err, "error sending alert email")
	}

	span.SetAttributes(attribute.String("lettermint.message_id", res.MessageID))
	return nil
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
