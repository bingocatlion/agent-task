// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type TaskHandoffReceipt struct {
	Fingerprint  string
	Response     string
	WantsNext    bool
	NextResolved bool
}

func ReadTaskHandoffReceipt(ctx context.Context, tx *sql.Tx, agent, request string) (TaskHandoffReceipt, error) {
	var row TaskHandoffReceipt
	err := tx.QueryRowContext(ctx, `SELECT fingerprint,response,wants_next,next_resolved FROM handoff_requests
		WHERE agent=? AND request_id=?`, agent, request).Scan(&row.Fingerprint, &row.Response, &row.WantsNext, &row.NextResolved)
	return row, err
}

func SaveTaskHandoffReceipt(ctx context.Context, tx *sql.Tx, agent, request string, row TaskHandoffReceipt) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO handoff_requests(agent,request_id,fingerprint,response,wants_next)
		VALUES(?,?,?,?,?)`, agent, request, row.Fingerprint, row.Response, row.WantsNext)
	return err
}

func UpdateTaskHandoffResponse(ctx context.Context, tx *sql.Tx, agent, request, response string) error {
	_, err := tx.ExecContext(ctx, "UPDATE handoff_requests SET response=? WHERE agent=? AND request_id=?", response, agent, request)
	return err
}

func ResolveTaskHandoffNext(ctx context.Context, tx *sql.Tx, agent, request string) error {
	_, err := tx.ExecContext(ctx, "UPDATE handoff_requests SET next_resolved=1 WHERE agent=? AND request_id=?", agent, request)
	return err
}

func HasReturnedHandoffReceipt(ctx context.Context, tx *sql.Tx, project, principal, request string) (bool, error) {
	var found bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM return_postgres_handoff_receipts
		WHERE project=? AND principal=? AND request_id=?)`, project, principal, request).Scan(&found)
	return found, err
}

func ReadReturnedHandoffReceipt(ctx context.Context, tx *sql.Tx, project, principal, request string) (string, storage.Receipt, error) {
	var tenant string
	var receipt storage.Receipt
	err := tx.QueryRowContext(ctx, `SELECT source_tenant,fingerprint,body FROM return_postgres_handoff_receipts
		WHERE project=? AND principal=? AND request_id=?`, project, principal, request).
		Scan(&tenant, &receipt.Fingerprint, &receipt.Body)
	return tenant, receipt, err
}

func FindReturnedCommandReceipt(ctx context.Context, tx *sql.Tx, key storage.CommandKey) (string, storage.Receipt, bool, error) {
	var tenant string
	var receipt storage.Receipt
	err := tx.QueryRowContext(ctx, `SELECT source_tenant,fingerprint,body FROM return_postgres_command_receipts
		WHERE project=? AND principal=? AND kind=? AND request_id=?`, key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&tenant, &receipt.Fingerprint, &receipt.Body)
	if errors.Is(err, sql.ErrNoRows) {
		return "", receipt, false, nil
	}
	return tenant, receipt, err == nil, err
}

func FindReturnedClaimReceipt(ctx context.Context, tx *sql.Tx, key storage.CommandKey) (string, storage.Receipt, bool, error) {
	var tenant string
	var receipt storage.Receipt
	err := tx.QueryRowContext(ctx, `SELECT source_tenant,fingerprint,credential_fingerprint,body
		FROM return_postgres_claim_receipts WHERE project=? AND principal=? AND kind=? AND request_id=?`,
		key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&tenant, &receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body)
	if errors.Is(err, sql.ErrNoRows) {
		return "", receipt, false, nil
	}
	return tenant, receipt, err == nil, err
}
