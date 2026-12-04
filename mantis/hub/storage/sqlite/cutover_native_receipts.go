// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func projectCutoverPostgresReceipts(ctx context.Context, db *sql.DB, tenant string, image *storage.CutoverImage, version int) error {
	if version < 48 {
		return nil
	}
	source := "return_postgres_command_receipts"
	projections := []cutoverProjection{
		{"postgres_review_command_receipts", "", `SELECT project,principal,kind,request_id,fingerprint,'',body
			FROM return_postgres_command_receipts WHERE kind='review-task' ORDER BY project,principal,request_id`},
		{"postgres_creation_command_receipts", "", `SELECT project,principal,kind,request_id,fingerprint,'',body
			FROM return_postgres_command_receipts WHERE kind='create-task' ORDER BY project,principal,request_id`},
	}
	if version == 48 {
		source = "return_postgres_review_receipts"
		projections = []cutoverProjection{{"postgres_review_command_receipts", "", `SELECT project,principal,'review-task',request_id,fingerprint,'',body
			FROM return_postgres_review_receipts ORDER BY project,principal,request_id`}}
	}
	if image.Deferred[source] == 0 {
		return nil
	}
	var foreignTenant bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+quoteCutoverName(source)+` WHERE source_tenant<>?)`, tenant).
		Scan(&foreignTenant); err != nil {
		return err
	}
	if foreignTenant {
		return errors.New("native command receipt fingerprints require the original PostgreSQL tenant")
	}
	const columns = "project_id principal_id kind request_id fingerprint credential_fingerprint body"
	for i := range projections {
		projections[i].columns = columns
	}
	tables := cutoverTables(db, tenant, projections)
	for i := range tables {
		tables[i].Relation = "command_receipts"
	}
	image.Tables = append(image.Tables, tables...)
	delete(image.Deferred, source)
	return nil
}

func projectCutoverPostgresClaims(ctx context.Context, db *sql.DB, tenant string, image *storage.CutoverImage) error {
	const source = "return_postgres_claim_receipts"
	if image.Deferred[source] == 0 {
		return nil
	}
	var foreignTenant bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM return_postgres_claim_receipts WHERE source_tenant<>?)`, tenant).
		Scan(&foreignTenant); err != nil {
		return err
	}
	if foreignTenant {
		return errors.New("native claim receipts require the original PostgreSQL tenant")
	}
	tables := cutoverTables(db, tenant, []cutoverProjection{{
		"postgres_claim_command_receipts", "project_id principal_id kind request_id fingerprint credential_fingerprint body",
		`SELECT project,principal,kind,request_id,fingerprint,credential_fingerprint,body FROM return_postgres_claim_receipts
		ORDER BY project,principal,kind,request_id`,
	}})
	tables[0].Relation = "command_receipts"
	image.Tables = append(image.Tables, tables...)
	delete(image.Deferred, source)
	return nil
}

func projectCutoverPostgresHandoffs(ctx context.Context, db *sql.DB, tenant string, image *storage.CutoverImage) error {
	const source = "return_postgres_handoff_receipts"
	if image.Deferred[source] == 0 {
		return nil
	}
	var foreignTenant bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM return_postgres_handoff_receipts WHERE source_tenant<>?)`, tenant).
		Scan(&foreignTenant); err != nil {
		return err
	}
	if foreignTenant {
		return errors.New("native handoff receipts require the original PostgreSQL tenant")
	}
	tables := cutoverTables(db, tenant, []cutoverProjection{{
		"postgres_handoff_command_receipts", "project_id principal_id kind request_id fingerprint credential_fingerprint body",
		`SELECT project,principal,'task-handoff',request_id,fingerprint,'',body FROM return_postgres_handoff_receipts
		ORDER BY project,principal,request_id`,
	}})
	tables[0].Relation = "command_receipts"
	image.Tables = append(image.Tables, tables...)
	delete(image.Deferred, source)
	return nil
}
