package s4qltest_test

import (
	"testing"

	"maragu.dev/is"

	"app/s4qltest"
)

func TestNewDatabase(t *testing.T) {
	t.Parallel()

	t.Run("gives a migrated database of its own, with only the commit of the migration", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)

		checks, err := db.GetChecks(t.Context())
		is.NotError(t, err)
		is.Equal(t, 0, len(checks))
		is.Equal(t, 1, s4qltest.CountCommits(t, db))
	})
}

func TestRestart(t *testing.T) {
	t.Parallel()

	t.Run("gives a new instance of the same database, holding the lease", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		db = s4qltest.Restart(t, db)

		_, err := db.GetChecks(t.Context())
		is.NotError(t, err)
	})
}
