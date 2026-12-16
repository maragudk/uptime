package s4ql_test

import (
	"testing"
	"time"

	"maragu.dev/is"

	"app/model"
	"app/s4qltest"
)

var created = time.Date(2026, 12, 16, 12, 0, 0, 123456789, time.UTC)

func newOutbound() model.Check {
	return model.Check{
		ID:      model.NewID("c_"),
		Kind:    model.KindOutbound,
		Name:    "https://example.com",
		URL:     "https://example.com",
		Status:  model.StatusUp,
		Since:   created,
		Created: created,
	}
}

func newInbound() model.Check {
	return model.Check{
		ID:       model.NewID("c_"),
		Kind:     model.KindInbound,
		Name:     "Nightly backup",
		Interval: 24 * time.Hour,
		Status:   model.StatusUp,
		Since:    created,
		Created:  created,
	}
}

func TestDatabase_Checks(t *testing.T) {
	t.Parallel()

	t.Run("creates, gets, updates, and deletes checks, which survive a restart", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		outbound, inbound := newOutbound(), newInbound()

		is.NotError(t, db.CreateCheck(t.Context(), outbound))
		is.NotError(t, db.CreateCheck(t.Context(), inbound))

		inbound.Name = "Weekly backup"
		inbound.Interval = 7 * 24 * time.Hour
		is.NotError(t, db.UpdateCheck(t.Context(), inbound))

		db = s4qltest.Restart(t, db)

		checks, err := db.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, 2, len(checks))
		for _, c := range checks {
			switch c.ID {
			case outbound.ID:
				is.Equal(t, outbound, c)
			case inbound.ID:
				is.Equal(t, inbound, c)
			default:
				t.Fatal("unexpected check", c.ID)
			}
		}

		is.NotError(t, db.DeleteCheck(t.Context(), outbound.ID))
		checks, err = db.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(checks))
		is.Equal(t, inbound.ID, checks[0].ID)
	})

	t.Run("returns ErrCheckNotFound when updating, deleting, or transitioning a check that doesn't exist", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		c := newOutbound()

		is.Error(t, model.ErrCheckNotFound, db.UpdateCheck(t.Context(), c))
		is.Error(t, model.ErrCheckNotFound, db.DeleteCheck(t.Context(), c.ID))
		is.Error(t, model.ErrCheckNotFound, db.SaveTransition(t.Context(), c.ID, model.StatusDown, created, model.Alert{ID: model.NewID("a_"), CheckID: c.ID}))
	})
}

func TestDatabase_SaveTransition(t *testing.T) {
	t.Parallel()

	t.Run("saves the status and the alert in one commit", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		c := newOutbound()
		is.NotError(t, db.CreateCheck(t.Context(), c))
		before := s4qltest.CountCommits(t, db)

		down := created.Add(time.Hour)
		alert := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusDown, Time: down}
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down, alert))

		is.Equal(t, before+1, s4qltest.CountCommits(t, db))

		checks, err := db.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, model.StatusDown, checks[0].Status)
		is.True(t, down.Equal(checks[0].Since))

		alerts, err := db.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))
		is.Equal(t, alert, alerts[0])
	})

	t.Run("changes nothing when saving the same transition and alert again", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		c := newOutbound()
		is.NotError(t, db.CreateCheck(t.Context(), c))

		down := created.Add(time.Hour)
		alert := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusDown, Time: down}
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down, alert))
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down, alert))

		alerts, err := db.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))
		is.Equal(t, alert, alerts[0])
	})

	t.Run("returns nil without writing when saving a saved transition again after its check was deleted", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		c := newOutbound()
		is.NotError(t, db.CreateCheck(t.Context(), c))

		down := created.Add(time.Hour)
		alert := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusDown, Time: down}
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down, alert))
		is.NotError(t, db.DeleteCheck(t.Context(), c.ID))
		before := s4qltest.CountCommits(t, db)

		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down, alert))
		is.Equal(t, before, s4qltest.CountCommits(t, db))

		other := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusUp, Time: down.Add(time.Hour)}
		is.Error(t, model.ErrCheckNotFound, db.SaveTransition(t.Context(), c.ID, model.StatusUp, other.Time, other))
	})
}

func TestDatabase_GetAlerts(t *testing.T) {
	t.Parallel()

	t.Run("gets alerts oldest first, and deletes them", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		c := newOutbound()
		is.NotError(t, db.CreateCheck(t.Context(), c))

		up := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusUp, Time: created.Add(2 * time.Minute)}
		down := model.Alert{ID: model.NewID("a_"), CheckID: c.ID, CheckKind: c.Kind, CheckName: c.Name, Status: model.StatusDown, Time: created.Add(time.Minute)}
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusDown, down.Time, down))
		is.NotError(t, db.SaveTransition(t.Context(), c.ID, model.StatusUp, up.Time, up))

		alerts, err := db.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 2, len(alerts))
		is.Equal(t, down.ID, alerts[0].ID)
		is.Equal(t, up.ID, alerts[1].ID)

		is.NotError(t, db.DeleteAlert(t.Context(), down.ID))
		alerts, err = db.GetAlerts(t.Context())
		is.NotError(t, err)
		is.Equal(t, 1, len(alerts))
		is.Equal(t, up.ID, alerts[0].ID)
	})
}
