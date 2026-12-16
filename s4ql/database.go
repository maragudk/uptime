// Package s4ql stores checks and alerts in s4ql, a SQL database on S3.
package s4ql

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"
	"maragu.dev/errors"
	"maragu.dev/s4ql"
)

// Database of checks and alerts.
type Database struct {
	DB   *sql.DB
	opts s4ql.Options
}

// NewDatabaseOptions for [NewDatabase].
type NewDatabaseOptions struct {
	Bucket          string
	Prefix          string
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	PathStyle       bool
	CacheDir        string
	Log             *slog.Logger
	TracerProvider  trace.TracerProvider
}

// NewDatabase with the given options, which isn't connected until [Database.Connect].
// A nil Log discards.
func NewDatabase(opts NewDatabaseOptions) *Database {
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}

	return &Database{
		opts: s4ql.Options{
			Bucket:          opts.Bucket,
			Prefix:          opts.Prefix,
			Endpoint:        opts.Endpoint,
			Region:          opts.Region,
			AccessKeyID:     opts.AccessKeyID,
			SecretAccessKey: opts.SecretAccessKey,
			PathStyle:       opts.PathStyle,
			CacheDir:        opts.CacheDir,
			Logger:          opts.Log,
			TracerProvider:  opts.TracerProvider,
		},
	}
}

// Connect to the database. It doesn't contact S3 or wait for the lease, see [Database.Ping].
func (d *Database) Connect(ctx context.Context) error {
	db, err := s4ql.Open(ctx, d.opts)
	if err != nil {
		return errors.Wrap(err, "error opening s4ql database")
	}
	d.DB = db
	return nil
}

// Ping the database, waiting until this instance holds the lease or the context is done.
func (d *Database) Ping(ctx context.Context) error {
	if err := d.DB.PingContext(ctx); err != nil {
		return errors.Wrap(err, "error waiting for the s4ql lease")
	}
	return nil
}

// Serving returns nil if this instance holds the lease now, without waiting for it.
func (d *Database) Serving(ctx context.Context) error {
	if _, err := d.DB.ExecContext(ctx, "select 1"); err != nil {
		return errors.Wrap(err, "error checking that the database serves")
	}
	return nil
}

// Close the database, releasing the lease.
func (d *Database) Close() error {
	if d.DB == nil {
		return nil
	}
	return d.DB.Close()
}

// Prefix of the database's keys in the bucket.
func (d *Database) Prefix() string {
	return d.opts.Prefix
}

// Migrate the database by creating its tables, if they don't exist, in one transaction.
// s4ql writes nothing for a transaction that changes nothing, so this writes only the first time.
func (d *Database) Migrate(ctx context.Context) error {
	tx, err := d.DB.BeginTx(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "error beginning transaction")
	}
	defer func() {
		_ = tx.Rollback()
	}()

	_, err = tx.ExecContext(ctx, `
		create table if not exists checks (
			id text primary key,
			kind text not null,
			name text not null,
			url text not null,
			interval_seconds int not null,
			status text not null,
			since text not null,
			created text not null
		) strict, without rowid;

		create table if not exists alerts (
			id text primary key,
			check_id text not null,
			check_kind text not null,
			check_name text not null,
			status text not null,
			time text not null
		) strict, without rowid;`)
	if err != nil {
		return errors.Wrap(err, "error creating tables")
	}

	if err := tx.Commit(); err != nil {
		return errors.Wrap(err, "error committing migration")
	}
	return nil
}

// timeFormat of times in the database, which sorts as text in time order.
const timeFormat = "2006-01-02T15:04:05.000000000Z"

func formatTime(t time.Time) string {
	return t.UTC().Format(timeFormat)
}

func parseTime(s string) (time.Time, error) {
	t, err := time.Parse(timeFormat, s)
	if err != nil {
		return time.Time{}, errors.Wrap(err, "error parsing time %q", s)
	}
	return t, nil
}
