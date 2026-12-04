// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const mongoDocumentReceiptBatch = "mongo_document_receipts"

type mongoContentKey struct{ project, key string }

type mongoDocuments struct {
	open       func(context.Context) (storage.CutoverDocuments, error)
	count      int64
	sourceKeys int64
	receipts   int64
}

func mongoStageDocumentReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var rows [][]any
	for _, receipt := range image.KnowledgeReceipts {
		if receipt.Kind != storage.DocumentWriteKind {
			continue
		}
		if receipt.Receipt.CredentialFingerprint != "" || image.OpenDocuments == nil {
			return mongoStageProjection{}, errors.New("invalid MongoDB document receipt projection")
		}
		rows = append(rows, scyllaReceiptRow(image.Tenant, receipt.CommandKey, receipt.Receipt))
	}
	count := int64(len(rows))
	return mongoStageProjection{
		batches:     []mongoStageBatch{{scyllaReceiptTable(mongoDocumentReceiptBatch, rows), count}},
		oldDeferred: map[string]int64{"command_receipts": count},
	}, nil
}

func (s *Schema) stageMongoDocuments(ctx context.Context, tx pgx.Tx, tenant string, docs mongoDocuments, copied map[string]int64, augment bool) error {
	if docs.count == 0 {
		return nil
	}
	if _, err := s.stageCutoverDocuments(ctx, tx, tenant, docs.open, copied, augment); err != nil {
		return err
	}
	if copied["plan_documents"] != docs.count {
		return errors.New("MongoDB document staging count differs from the source archive")
	}
	return nil
}

// verifyMongoDocuments compares decrypted bodies in revision order, since target
// encryption uses independent keys and randomized envelopes.
func (s *Schema) verifyMongoDocuments(ctx context.Context, tx pgx.Tx, tenant string, docs mongoDocuments, usedKeys map[mongoContentKey]bool) (resultErr error) {
	if docs.count == 0 {
		return nil
	}
	keyring, err := s.contentKeys()
	if err != nil {
		return err
	}
	source, err := docs.open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, source.Close()) }()
	rows, err := tx.Query(ctx, `SELECT project_id,change_key,task_id,name,version,media_type,author,created_at,content_size,content_domain,content
		FROM mantis.plan_documents WHERE tenant_id=$1
		ORDER BY project_id COLLATE "C",change_key COLLATE "C",task_id COLLATE "C",name COLLATE "C",version`, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	var seen int64
	for rows.Next() {
		var actual runtimeDocument
		if err := rows.Scan(&actual.Project, &actual.Change, &actual.TaskID, &actual.Name, &actual.Version, &actual.MediaType, &actual.Author,
			&actual.Created, &actual.Size, &actual.domain, &actual.ciphertext); err != nil {
			return err
		}
		if !source.Next() {
			return errors.Join(mongoTargetRowMismatch("plan_documents"), source.Err())
		}
		keyID, err := storage.ContentEnvelopeKeyID(actual.ciphertext)
		if err != nil || actual.domain != "document" {
			return mongoTargetRowMismatch("plan_documents")
		}
		keys := runtimePlanKeys{keyring: keyring, project: actual.Project, scope: runtimePlanKeyNamespace + tenant}
		if err := matchMongoDocument(source, actual, keys); err != nil {
			return err
		}
		usedKeys[mongoContentKey{actual.Project, keyID}] = true
		seen++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if source.Next() || seen != docs.count {
		return mongoTargetRowMismatch("plan_documents")
	}
	if err := source.Err(); err != nil {
		return err
	}
	return nil
}

func matchMongoDocument(source storage.CutoverDocuments, actual runtimeDocument, keys runtimePlanKeys) error {
	expected, err := source.Document()
	defer clear(expected.Content)
	if err != nil {
		return err
	}
	actual.Created = actual.Created.UTC()
	if actual.DocumentMeta != expected.DocumentMeta {
		return mongoTargetRowMismatch("plan_documents")
	}
	body, err := actual.open(keys)
	defer clear(body)
	if err != nil || !bytes.Equal(body, expected.Content) {
		return mongoTargetRowMismatch("plan_documents")
	}
	return nil
}
