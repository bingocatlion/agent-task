// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnDocuments preserves the source snapshot until target verification or staging finishes.
func (s *Schema) WithVerifiedMongoReturnDocuments(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnDocuments) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, returnDocumentReceiptPredicate)
		if err != nil {
			return err
		}
		open := func(ctx context.Context) (storage.CutoverDocuments, error) {
			rows, err := tx.Query(ctx, `SELECT project_id,change_key,task_id,name,version,media_type,author,created_at,content_size,content_domain,content
				FROM mantis.plan_documents WHERE tenant_id=$1
				ORDER BY project_id COLLATE "C",change_key COLLATE "C",task_id COLLATE "C",name COLLATE "C",version`, tenant)
			if err != nil {
				return nil, err
			}
			return &mongoReturnDocumentStream{Rows: rows, schema: s, tenant: tenant}, nil
		}
		return consume(ctx, storage.MongoReturnDocuments{Source: source, Open: open, Receipts: receipts})
	})
}

func readMongoReturnReceipts(ctx context.Context, tx pgx.Tx, tenant, predicate string) ([]storage.RuntimeArchiveReceipt, error) {
	return collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body
		FROM mantis.command_receipts WHERE tenant_id=$1 AND `+predicate+`
		ORDER BY project_id COLLATE "C",principal_id COLLATE "C",kind COLLATE "C",request_id COLLATE "C"`,
		func(row pgx.CollectableRow) (storage.RuntimeArchiveReceipt, error) {
			var receipt storage.RuntimeArchiveReceipt
			err := row.Scan(&receipt.Project, &receipt.Principal, &receipt.Kind, &receipt.RequestID,
				&receipt.Receipt.Fingerprint, &receipt.Receipt.CredentialFingerprint, &receipt.Receipt.Body)
			return receipt, err
		})
}

type mongoReturnDocumentStream struct {
	pgx.Rows
	schema *Schema
	tenant string
}

func (r *mongoReturnDocumentStream) Document() (storage.Document, error) {
	var row runtimeDocument
	err := r.Scan(&row.Project, &row.Change, &row.TaskID, &row.Name, &row.Version, &row.MediaType, &row.Author, &row.Created,
		&row.Size, &row.domain, &row.ciphertext)
	if err != nil {
		return storage.Document{}, err
	}
	ring, err := r.schema.contentKeys()
	if err != nil {
		return storage.Document{}, err
	}
	row.Created = row.Created.UTC()
	body, err := row.open(runtimePlanKeys{keyring: ring, project: row.Project, scope: runtimePlanKeyNamespace + r.tenant})
	return storage.Document{DocumentMeta: row.DocumentMeta, Content: body}, err
}

func (r *mongoReturnDocumentStream) Close() error {
	r.Rows.Close()
	return r.Err()
}
