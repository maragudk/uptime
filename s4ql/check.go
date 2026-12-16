package s4ql

import (
	"context"
	"database/sql"
	"time"

	"maragu.dev/errors"

	"app/model"
)

// GetChecks in the database, in no particular order.
func (d *Database) GetChecks(ctx context.Context) ([]model.Check, error) {
	rows, err := d.DB.QueryContext(ctx, `select id, kind, name, url, interval_seconds, status, since, created from checks`)
	if err != nil {
		return nil, errors.Wrap(err, "error querying checks")
	}
	defer func() {
		_ = rows.Close()
	}()

	var checks []model.Check
	for rows.Next() {
		var c model.Check
		var intervalSeconds int64
		var since, created string
		if err := rows.Scan(&c.ID, &c.Kind, &c.Name, &c.URL, &intervalSeconds, &c.Status, &since, &created); err != nil {
			return nil, errors.Wrap(err, "error scanning check")
		}
		c.Interval = time.Duration(intervalSeconds) * time.Second
		if c.Since, err = parseTime(since); err != nil {
			return nil, err
		}
		if c.Created, err = parseTime(created); err != nil {
			return nil, err
		}
		checks = append(checks, c)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "error reading checks")
	}
	return checks, nil
}

// CreateCheck in the database.
func (d *Database) CreateCheck(ctx context.Context, c model.Check) error {
	_, err := d.DB.ExecContext(ctx,
		`insert into checks (id, kind, name, url, interval_seconds, status, since, created) values (?, ?, ?, ?, ?, ?, ?, ?)`,
		string(c.ID), string(c.Kind), c.Name, c.URL, int64(c.Interval/time.Second), string(c.Status), formatTime(c.Since), formatTime(c.Created))
	if err != nil {
		return errors.Wrap(err, "error inserting check")
	}
	return nil
}

// UpdateCheck configuration, which is its name, URL, and interval.
// Returns [model.ErrCheckNotFound] if there is no check with the ID.
func (d *Database) UpdateCheck(ctx context.Context, c model.Check) error {
	res, err := d.DB.ExecContext(ctx, `update checks set name = ?, url = ?, interval_seconds = ? where id = ?`,
		c.Name, c.URL, int64(c.Interval/time.Second), string(c.ID))
	if err != nil {
		return errors.Wrap(err, "error updating check")
	}
	return checkAffected(res)
}

// DeleteCheck with the given ID. Its alerts stay.
// Returns [model.ErrCheckNotFound] if there is no check with the ID.
func (d *Database) DeleteCheck(ctx context.Context, id model.ID) error {
	res, err := d.DB.ExecContext(ctx, `delete from checks where id = ?`, string(id))
	if err != nil {
		return errors.Wrap(err, "error deleting check")
	}
	return checkAffected(res)
}

// checkAffected rows of a statement on one check, which is none for a check that doesn't exist.
func checkAffected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return errors.Wrap(err, "error getting affected rows")
	}
	if n == 0 {
		return model.ErrCheckNotFound
	}
	return nil
}

// SaveTransition of the check with the given ID to the given status, and the alert about it, in one
// transaction, so the alert is saved if and only if the transition is. Saving the same transition and
// alert again changes nothing, also once the check is deleted, as long as the alert isn't.
// Returns [model.ErrCheckNotFound] if there is neither a check with the ID nor an alert with the alert's ID.
func (d *Database) SaveTransition(ctx context.Context, id model.ID, status model.Status, since time.Time, alert model.Alert) error {
	tx, err := d.DB.BeginTx(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "error beginning transaction")
	}
	defer func() {
		_ = tx.Rollback()
	}()

	res, err := tx.ExecContext(ctx, `update checks set status = ?, since = ? where id = ?`, string(status), formatTime(since), string(id))
	if err != nil {
		return errors.Wrap(err, "error updating check status")
	}
	if err := checkAffected(res); err != nil {
		if !errors.Is(err, model.ErrCheckNotFound) {
			return err
		}
		return alertSaved(ctx, tx, alert.ID)
	}

	_, err = tx.ExecContext(ctx, `insert into alerts (id, check_id, check_kind, check_name, status, time) values (?, ?, ?, ?, ?, ?)
		on conflict (id) do nothing`,
		string(alert.ID), string(alert.CheckID), string(alert.CheckKind), alert.CheckName, string(alert.Status), formatTime(alert.Time))
	if err != nil {
		return errors.Wrap(err, "error inserting alert")
	}

	if err := tx.Commit(); err != nil {
		return errors.Wrap(err, "error committing transition")
	}
	return nil
}

// alertSaved returns nil if the alert with the given ID is saved, and [model.ErrCheckNotFound] if not,
// for a transition whose check doesn't exist.
func alertSaved(ctx context.Context, tx *sql.Tx, id model.ID) error {
	var found string
	err := tx.QueryRowContext(ctx, `select id from alerts where id = ?`, string(id)).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return model.ErrCheckNotFound
	}
	if err != nil {
		return errors.Wrap(err, "error querying alert")
	}
	return nil
}

// GetAlerts, oldest first.
func (d *Database) GetAlerts(ctx context.Context) ([]model.Alert, error) {
	rows, err := d.DB.QueryContext(ctx, `select id, check_id, check_kind, check_name, status, time from alerts order by time, id`)
	if err != nil {
		return nil, errors.Wrap(err, "error querying alerts")
	}
	defer func() {
		_ = rows.Close()
	}()

	var alerts []model.Alert
	for rows.Next() {
		var a model.Alert
		var t string
		if err := rows.Scan(&a.ID, &a.CheckID, &a.CheckKind, &a.CheckName, &a.Status, &t); err != nil {
			return nil, errors.Wrap(err, "error scanning alert")
		}
		if a.Time, err = parseTime(t); err != nil {
			return nil, err
		}
		alerts = append(alerts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "error reading alerts")
	}
	return alerts, nil
}

// DeleteAlert with the given ID.
func (d *Database) DeleteAlert(ctx context.Context, id model.ID) error {
	if _, err := d.DB.ExecContext(ctx, `delete from alerts where id = ?`, string(id)); err != nil {
		return errors.Wrap(err, "error deleting alert")
	}
	return nil
}
