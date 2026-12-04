// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"time"

	"mantis.local/mantis/hub/storage"
)

// Registration reads exclude the claim proof digest from public projections.
const registrationColumns = `id,project,name,scope,state,created,expires,updated`

func scanRegistration(row interface{ Scan(...any) error }) (storage.RuntimeRegistration, error) {
	var out storage.RuntimeRegistration
	var created, deadline, updated int64
	if err := row.Scan(&out.ID, &out.Project, &out.Name, &out.Scope, &out.State, &created, &deadline, &updated); err != nil {
		return storage.RuntimeRegistration{}, err
	}
	out.Created, out.Expires, out.Updated = time.UnixMilli(created).UTC(), time.UnixMilli(deadline).UTC(), time.UnixMilli(updated).UTC()
	return out, nil
}

func ListRegistrations(ctx context.Context, db *sql.DB, project string) ([]storage.RuntimeRegistration, error) {
	rows, err := db.QueryContext(ctx, `SELECT `+registrationColumns+` FROM agent_registrations WHERE project=?
		ORDER BY state<>'pending', created DESC, id LIMIT ?`, project, storage.RegistrationPageSize)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []storage.RuntimeRegistration{}
	for rows.Next() {
		item, err := scanRegistration(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func ReadRegistration(ctx context.Context, tx *sql.Tx, project, id string) (storage.RuntimeRegistration, error) {
	return scanRegistration(tx.QueryRowContext(ctx, `SELECT `+registrationColumns+` FROM agent_registrations WHERE id=? AND project=?`, id, project))
}

func ReadRegistrationByProof(ctx context.Context, tx *sql.Tx, id, digest string) (storage.RuntimeRegistration, error) {
	return scanRegistration(tx.QueryRowContext(ctx, `SELECT `+registrationColumns+` FROM agent_registrations WHERE id=? AND proof_hash=?`, id, digest))
}

func SetRegistrationState(ctx context.Context, tx *sql.Tx, id, state string, now int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE agent_registrations SET state=?,updated=? WHERE id=?`, state, now, id)
	return err
}

type ExpiredRegistration struct {
	ID, Project string
}

func ExpireRegistrations(ctx context.Context, tx *sql.Tx, now int64) ([]ExpiredRegistration, error) {
	rows, err := tx.QueryContext(ctx, `UPDATE agent_registrations SET state='expired',updated=?
		WHERE id IN (SELECT id FROM agent_registrations WHERE state IN ('pending','approved') AND expires<=?
		ORDER BY expires,id LIMIT ?) RETURNING id,project`, now, now, storage.RegistrationPageSize)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var expired []ExpiredRegistration
	for rows.Next() {
		var item ExpiredRegistration
		if err := rows.Scan(&item.ID, &item.Project); err != nil {
			return nil, err
		}
		expired = append(expired, item)
	}
	return expired, rows.Err()
}
