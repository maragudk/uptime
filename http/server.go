// Package http serves uptime over HTTP: the inbound check endpoint, and the MCP server that manages the
// checks.
package http

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"

	"app/model"
)

// monitor the server serves.
type monitor interface {
	Ready() bool
	ReceiveInbound(ctx context.Context, id model.ID) error
	GetChecks() []model.Check
	AddOutboundCheck(ctx context.Context, u string) (model.Check, error)
	ChangeOutboundCheck(ctx context.Context, id model.ID, u string) (model.Check, error)
	AddInboundCheck(ctx context.Context, name string, interval time.Duration) (model.Check, error)
	ChangeInboundCheck(ctx context.Context, id model.ID, name string, interval time.Duration) (model.Check, error)
	RemoveCheck(ctx context.Context, id model.ID) error
}

// Server over HTTP.
type Server struct {
	address string
	handler http.Handler
	log     *slog.Logger
}

// NewServerOptions for [NewServer]. A nil Log discards.
type NewServerOptions struct {
	Address string
	Log     *slog.Logger
	Monitor monitor
}

// NewServer which answers every request with 503 Service Unavailable until the monitor is ready.
func NewServer(opts NewServerOptions) *Server {
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}

	mux := http.NewServeMux()
	Inbound(mux, opts.Log, opts.Monitor)
	MCP(mux, opts.Log, opts.Monitor)

	return &Server{
		address: opts.Address,
		handler: openTelemetry(ready(opts.Monitor, mux)),
		log:     opts.Log,
	}
}

// Handler of the server, for testing.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Start the server and block until the context is done, then shut it down gracefully.
func (s *Server) Start(ctx context.Context) error {
	server := &http.Server{
		Addr:              s.address,
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errs := make(chan error, 1)
	go func() {
		s.log.Info("Starting server", "address", s.address)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
		close(errs)
	}()

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
	}

	s.log.Info("Stopping server")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	return <-errs
}

// ready answers every request with 503 Service Unavailable until the monitor is ready, which is when
// this instance holds the database lease.
func ready(m monitor, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !m.Ready() {
			http.Error(w, "Service Unavailable: waiting for the database lease", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// openTelemetry starts a server span for each request, named after its route once routed.
//
// Trace context arriving with a request never becomes the span's parent, so every request is a root
// span. A request with remote trace context gets that as a span link instead, which keeps the
// correlation without letting the caller decide how this service's traces are grouped and sampled.
func openTelemetry(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.Method
		}),
		otelhttp.WithPublicEndpointFn(func(r *http.Request) bool {
			return trace.SpanContextFromContext(r.Context()).IsRemote()
		}),
	)
}
