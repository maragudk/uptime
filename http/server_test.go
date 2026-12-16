package http_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maragu.dev/is"

	apphttp "app/http"
	"app/s4qltest"
	"app/servicetest"
)

// newServer for the monitor of the env, served by a test server.
func newServer(t *testing.T, e *servicetest.Env) *httptest.Server {
	t.Helper()

	s := httptest.NewServer(apphttp.NewServer(apphttp.NewServerOptions{Monitor: e.Monitor}).Handler())
	t.Cleanup(s.Close)
	return s
}

func post(t *testing.T, url string) *http.Response {
	t.Helper()

	res, err := http.Post(url, "text/plain", strings.NewReader("hi"))
	is.NotError(t, err)
	t.Cleanup(func() {
		_ = res.Body.Close()
	})
	return res
}

func TestServer(t *testing.T) {
	t.Parallel()

	t.Run("answers 503 on a spare instance while another instance holds the database lease", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		c, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)

		spare := servicetest.NewMonitor(t, s4qltest.NewSpare(t, e.DB), e.Clock, e.Lettermint, e.DeadMansSwitch.URL)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			// Waits for the lease until cancelled, since the other instance holds it
			_ = spare.Prepare(ctx)
			close(done)
		}()
		t.Cleanup(func() {
			cancel()
			<-done
		})

		spareServer := httptest.NewServer(apphttp.NewServer(apphttp.NewServerOptions{Monitor: spare}).Handler())
		t.Cleanup(spareServer.Close)

		is.Equal(t, http.StatusServiceUnavailable, post(t, spareServer.URL+"/inbound/"+string(c.ID)).StatusCode)
		is.Equal(t, http.StatusServiceUnavailable, post(t, spareServer.URL+"/mcp").StatusCode)

		// The instance holding the lease serves all the while
		is.Equal(t, http.StatusOK, post(t, newServer(t, e).URL+"/inbound/"+string(c.ID)).StatusCode)
	})

	t.Run("answers 404 for an unknown path", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		s := newServer(t, e)

		res, err := http.Get(s.URL + "/")
		is.NotError(t, err)
		_ = res.Body.Close()
		is.Equal(t, http.StatusNotFound, res.StatusCode)
	})
}
