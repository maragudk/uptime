package s4ql_test

import (
	"testing"

	"maragu.dev/is"

	"app/s4qltest"
)

func TestDatabase_Migrate(t *testing.T) {
	t.Parallel()

	t.Run("writes nothing when the tables exist, also after a restart", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		before := s4qltest.CountCommits(t, db)

		is.NotError(t, db.Migrate(t.Context()))
		db = s4qltest.Restart(t, db)
		is.NotError(t, db.Migrate(t.Context()))

		is.Equal(t, before, s4qltest.CountCommits(t, db))
	})
}
