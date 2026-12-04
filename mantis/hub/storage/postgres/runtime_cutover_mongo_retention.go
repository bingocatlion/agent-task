// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"

	"mantis.local/mantis/hub/storage"
)

func mongoStageKnowledgeRetentionReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var rows [][]any
	for _, receipt := range image.KnowledgeReceipts {
		if receipt.Kind != storage.KnowledgeRetentionKind {
			continue
		}
		key := storage.KnowledgeRetentionReceiptKey(receipt.Project, receipt.RequestID)
		if key != receipt.CommandKey || !identifier.MatchString(receipt.RequestID) || receipt.Receipt.CredentialFingerprint != "" {
			return mongoStageProjection{}, errors.New("invalid MongoDB knowledge retention receipt projection")
		}
		rows = append(rows, scyllaReceiptRow(image.Tenant, key, receipt.Receipt))
	}
	count := int64(len(rows))
	return mongoStageProjection{batches: []mongoStageBatch{{scyllaReceiptTable("mongo_knowledge_retention_receipts", rows), count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}
