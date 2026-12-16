package s4ql_test

import (
	"errors"
	"fmt"
	"testing"

	"maragu.dev/is"
	"maragu.dev/s4ql"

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

func TestDatabase_Serving(t *testing.T) {
	t.Parallel()

	t.Run("returns nil while the instance holds the lease, and an error on a spare", func(t *testing.T) {
		t.Parallel()

		db := s4qltest.NewDatabase(t)
		is.NotError(t, db.Serving(t.Context()))

		spare := s4qltest.NewSpare(t, db)
		err := spare.Serving(t.Context())
		is.True(t, errors.Is(err, s4ql.ErrNotServing), fmt.Sprint(err))
	})
}
