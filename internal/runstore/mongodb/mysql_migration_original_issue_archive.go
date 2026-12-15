// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	mysqlMongoIssueArchiveKind  = "mysql-mongodb-original-issue-bson"
	mysqlMongoIssueArchiveLimit = 32 << 20
)

type mysqlMongoIssueArchiveID struct {
	IssueID string `bson:"issue_archive"`
}

type mysqlMongoOriginalIssueBSON struct {
	ID   mysqlMongoIssueArchiveID `bson:"_id"`
	Kind string                   `bson:"kind"`
	Data []byte                   `bson:"data"`
}

// The source proof already binds the SQL Issue payload and scope. Archive
// the native BSON from the staged transaction as well so reverse migration
// can reproduce the originally verified native digest after an Issue edit.
func writeMySQLMongoOriginalIssueArchive(ctx context.Context, target mongoMigrationTarget, source executionstorage.MySQLMongoProjectSnapshot) (string, error) {
	if source.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion {
		return "", nil
	}
	var archive []mysqlMongoOriginalIssueBSON
	remaining := mysqlMongoIssueArchiveLimit
	for _, anchor := range source.IssueDispatchAnchors {
		if !anchor.Exists {
			continue
		}
		raw, err := target.execution.Collection(issueEntries).FindOne(ctx, idFilter(anchor.ID)).Raw()
		if err != nil || len(raw) > remaining || !validArchivedMySQLMongoIssue(anchor, raw) {
			return "", errors.New("MongoDB migration cannot archive the exact original Issue BSON")
		}
		remaining -= len(raw)
		record := mysqlMongoOriginalIssueBSON{ID: mysqlMongoIssueArchiveID{IssueID: anchor.ID}, Kind: mysqlMongoIssueArchiveKind, Data: raw}
		if _, err := target.journal.InsertOne(ctx, record); err != nil {
			return "", classifyMySQLMongoWrite(err)
		}
		archive = append(archive, record)
	}
	return digestMySQLMongoOriginalIssueArchive(archive)
}

func digestMySQLMongoOriginalIssueArchive(archive []mysqlMongoOriginalIssueBSON) (string, error) {
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode(mysqlMongoIssueArchiveKind); err != nil {
		return "", err
	}
	for _, record := range archive {
		if err := writer.Encode([]any{record.ID.IssueID, record.Data}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func validateMySQLMongoOriginalIssueArchive(receipt MySQLMongoProjectReceipt, proof mysqlMongoIssueDispatchProof) error {
	if receipt.NativeIssueArchiveSHA256 == "" {
		if len(proof.issueArchive) != 0 {
			return errors.New("MongoDB migration journal contains an unbound original Issue archive")
		}
		return nil
	}
	i := 0
	for _, anchor := range proof.anchors {
		if !anchor.Exists {
			continue
		}
		if i >= len(proof.issueArchive) {
			return errors.New("MongoDB migration journal is missing original Issue BSON")
		}
		record := proof.issueArchive[i]
		if record.ID.IssueID != anchor.ID || record.Kind != mysqlMongoIssueArchiveKind || !validArchivedMySQLMongoIssue(anchor, record.Data) {
			return errors.New("MongoDB migration original Issue BSON differs from its source proof")
		}
		i++
	}
	digest, err := digestMySQLMongoOriginalIssueArchive(proof.issueArchive)
	if err != nil || i != len(proof.issueArchive) || digest != receipt.NativeIssueArchiveSHA256 {
		return errors.New("MongoDB migration original Issue archive digest differs from its receipt")
	}
	return nil
}

func verifyMySQLMongoOriginalIssueArchiveReadback(ctx context.Context, db *mongo.Database, archive []mysqlMongoOriginalIssueBSON) error {
	for _, record := range archive {
		raw, err := db.Collection(issueEntries).FindOne(ctx, idFilter(record.ID.IssueID)).Raw()
		if err != nil || !bytes.Equal(raw, record.Data) {
			return errors.New("MongoDB migration native Issue differs from its archived original BSON")
		}
	}
	return nil
}

func validArchivedMySQLMongoIssue(anchor executionstorage.MySQLIssueDispatchAnchor, raw bson.Raw) bool {
	var doc issueDoc
	if raw.Validate() != nil || bson.Unmarshal(raw, &doc) != nil || doc.ID != anchor.ID || doc.Deleting ||
		len(doc.Images) != 0 || !sameMySQLMongoJSON(anchor.Payload, doc.Payload) {
		return false
	}
	issue, err := doc.issue()
	return err == nil && issue.LatestTaskID == anchor.LatestTaskID && issueDispatchAnchorMatches(anchor, issue)
}
