package service_test

import (
	"testing"
	"time"

	"maragu.dev/is"

	"app/model"
	"app/s4qltest"
	"app/servicetest"
)

func TestMonitor_checks(t *testing.T) {
	t.Parallel()

	t.Run("adds, changes, and removes checks of both kinds, which survive a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		is.Equal(t, model.KindOutbound, outbound.Kind)
		is.Equal(t, model.StatusUp, outbound.Status)

		e.Clock.Advance(time.Second)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), " Backup ", time.Hour)
		is.NotError(t, err)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, time.Hour, inbound.Interval)

		removed, err := e.Monitor.AddInboundCheck(t.Context(), "Removed", time.Hour)
		is.NotError(t, err)

		outbound, err = e.Monitor.ChangeOutboundCheck(t.Context(), outbound.ID, "https://example.org/health")
		is.NotError(t, err)
		is.Equal(t, "https://example.org/health", outbound.URL)
		is.Equal(t, "https://example.org/health", outbound.Name)

		inbound, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, "", 2*time.Hour)
		is.NotError(t, err)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, 2*time.Hour, inbound.Interval)

		inbound, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, "Nightly backup", 0)
		is.NotError(t, err)
		is.Equal(t, "Nightly backup", inbound.Name)
		is.Equal(t, 2*time.Hour, inbound.Interval)

		is.NotError(t, e.Monitor.RemoveCheck(t.Context(), removed.ID))

		e.Restart(t)

		checks := e.Monitor.GetChecks()
		is.Equal(t, 2, len(checks))
		is.Equal(t, outbound, checks[0])
		is.Equal(t, inbound, checks[1])
	})

	t.Run("writes nothing for a change that changes nothing", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		_, err = e.Monitor.ChangeOutboundCheck(t.Context(), outbound.ID, outbound.URL)
		is.NotError(t, err)
		_, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, inbound.Name, inbound.Interval)
		is.NotError(t, err)

		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("returns ErrCheckNotFound for an unknown ID, or a check of the other kind", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)

		_, err = e.Monitor.ChangeOutboundCheck(t.Context(), inbound.ID, "https://example.org")
		is.Error(t, model.ErrCheckNotFound, err)
		_, err = e.Monitor.ChangeInboundCheck(t.Context(), outbound.ID, "Backup", time.Hour)
		is.Error(t, model.ErrCheckNotFound, err)
		is.Error(t, model.ErrCheckNotFound, e.Monitor.RemoveCheck(t.Context(), "c_nope"))
	})

	t.Run("refuses invalid URLs, names, and intervals", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		for _, u := range []string{"", "example.com", "ftp://example.com", "https://", "http://exa mple.com", "https://me:secret@example.com"} {
			_, err := e.Monitor.AddOutboundCheck(t.Context(), u)
			is.True(t, err != nil, "expected an error for URL "+u)
		}

		for _, name := range []string{" ", "Back\nup", "Back\x00up"} {
			_, err := e.Monitor.AddInboundCheck(t.Context(), name, time.Hour)
			is.True(t, err != nil, "expected an error for name "+name)
		}

		for _, interval := range []time.Duration{0, -time.Hour, 59 * time.Second, time.Minute + time.Millisecond, 366 * 24 * time.Hour} {
			_, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", interval)
			is.True(t, err != nil, "expected an error for interval "+interval.String())
		}

		is.Equal(t, 0, len(e.Monitor.GetChecks()))
	})
}
