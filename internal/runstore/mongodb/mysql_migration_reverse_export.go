// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MongoMySQLReversePlan struct {
	Kind                        string         `json:"kind"`
	Version                     int            `json:"version"`
	ProjectID                   string         `json:"projectId"`
	ForwardBatchID              string         `json:"forwardBatchId"`
	OriginalMySQLIdentitySHA256 string         `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string         `json:"originalMySqlSha256"`
	AuthorizationSHA256         string         `json:"authorizationSha256"`
	FenceSHA256                 string         `json:"fenceSha256"`
	MongoSnapshotSHA256         string         `json:"mongoSnapshotSha256"`
	OriginalRunID               string         `json:"originalRunId"`
	OriginalRunIDs              []string       `json:"originalRunIds,omitempty"`
	NewRunIDs                   []string       `json:"newRunIds"`
	NewDispatches               int            `json:"newDispatches"`
	ProjectMetadataChanged      bool           `json:"projectMetadataChanged"`
	SourceSHA256                string         `json:"sourceSha256"`
	Counts                      map[string]int `json:"counts"`
}

type MongoMySQLReverseStageInput struct {
	Plan MongoMySQLReversePlan
	Rows []executionstorage.MySQLReverseStageRow
}

// PlanMongoMySQLReverse publishes evidence only after all source records have
// been assigned to exact MySQL rows or verified source-local projections.
func PlanMongoMySQLReverse(ctx context.Context, db *mongo.Database, source *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string,
) (MongoMySQLReversePlan, error) {
	result, err := readMongoMySQLReverseStageInput(ctx, db, source, intent, fenceSHA256)
	return result.Plan, err
}

// ReadMongoMySQLReverseStageInput is the typed source side for an isolated
// MySQL transaction. The operator's exact reverse digest must still match.
func ReadMongoMySQLReverseStageInput(ctx context.Context, db *mongo.Database, source *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256, sourceSHA256 string,
) (MongoMySQLReverseStageInput, error) {
	if !mongoMigrationSHA(sourceSHA256) {
		return MongoMySQLReverseStageInput{}, errors.New("MongoDB reverse staging input requires the exact source SHA-256 from the reverse plan")
	}
	result, err := readMongoMySQLReverseStageInput(ctx, db, source, intent, fenceSHA256)
	if err != nil {
		return MongoMySQLReverseStageInput{}, err
	}
	if result.Plan.SourceSHA256 != sourceSHA256 {
		return MongoMySQLReverseStageInput{}, errors.New("MongoDB reverse typed rows differ from the exact source SHA-256")
	}
	return result, nil
}

func readMongoMySQLReverseStageInput(ctx context.Context, db *mongo.Database, source *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string,
) (MongoMySQLReverseStageInput, error) {
	if !mongoMigrationSHA(fenceSHA256) {
		return MongoMySQLReverseStageInput{}, errors.New("MongoDB reverse export requires the exact sealed receipt SHA-256")
	}
	var result MongoMySQLReverseStageInput
	_, err := withMySQLMongoReverseSource(ctx, db, source, intent, fenceSHA256, false,
		func(tx context.Context, target mongoMigrationTarget, fence MySQLMongoReverseFenceReceipt,
			original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
		) error {
			var err error
			result, err = collectMongoMySQLReverseRows(tx, target, fence, fenceSHA256, original, baseline)
			return err
		})
	if err != nil {
		return MongoMySQLReverseStageInput{}, err
	}
	return result, nil
}

func collectMongoMySQLReverseRows(ctx context.Context, target mongoMigrationTarget, fence MySQLMongoReverseFenceReceipt,
	fenceSHA256 string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
) (MongoMySQLReverseStageInput, error) {
	var zero MongoMySQLReverseStageInput
	stage, err := verifyMySQLMongoHandoffStage(ctx, target, fence.Intent.Handoff, false)
	if err != nil {
		return zero, err
	}
	if stage.Version != original.Plan.Version || stage.OriginalRunID != original.Plan.OriginalRunID {
		return zero, errors.New("MongoDB reverse export version or original Run differs from its staged MySQL proof")
	}
	var originalIssues map[string][]byte
	var nativeIssues *mongoReverseIssueHistory
	format := 0
	if stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		format = stage.Version
		nativeIssues, err = readMongoReverseIssueHistory(ctx, target.execution, original)
		if err != nil {
			return zero, err
		}
		if original.OriginalDeliverySHA != "" {
			if nativeIssues != nil {
				return zero, errors.New("MongoDB inverse of original MR history does not accept new native Issue receipts")
			}
			format = executionstorage.MongoMySQLReverseOriginalDeliveryFormat
		} else if nativeIssues != nil {
			format = executionstorage.MongoMySQLReverseNativeIssueFormat
		}
		originalIssues, err = verifyMongoReverseOriginalIssueDispatch(ctx, target, original, stage.MySQLMongoProjectReceipt, nativeIssues)
		if err != nil {
			return zero, err
		}
	}
	name, err := mongoReverseOriginalProjectName(baseline)
	if err != nil {
		return zero, err
	}
	project, metadataChanged, err := proveMongoReverseOriginalNative(ctx, target.execution, original, originalIssues, nativeIssues, name, stage.NativeSHA256)
	if err != nil {
		return zero, err
	}
	rows := slices.Clone(baseline)
	rows = append(rows, original.OriginalDeliveryRows...)
	if metadataChanged {
		if err := patchMongoReverseProject(rows, project); err != nil {
			return zero, err
		}
	}
	codec := newMongoReverseCodec(target.execution, original, format)
	codec.issueHistory = nativeIssues
	if err := codec.collect(ctx, target.catalogVersion); err != nil {
		return zero, err
	}
	if nativeIssues != nil {
		rows, err = codec.projectIssueDispatchHistory(ctx, rows, originalIssues)
		if err != nil {
			return zero, err
		}
	}
	rows = append(rows, codec.rows...)
	planVersion := stage.Version
	if format != 0 {
		planVersion = format
	}
	plan := MongoMySQLReversePlan{Kind: "mongodb-mysql-reverse-plan", Version: planVersion,
		ProjectID: original.Plan.ProjectID, ForwardBatchID: stage.BatchID,
		OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256, OriginalMySQLSHA256: stage.SourceSHA256,
		AuthorizationSHA256: fence.Intent.AuthorizationSHA256, FenceSHA256: fenceSHA256, MongoSnapshotSHA256: fence.SnapshotSHA256,
		OriginalRunID: stage.OriginalRunID, NewRunIDs: slices.Clone(codec.runs), NewDispatches: codec.dispatches,
		ProjectMetadataChanged: metadataChanged,
	}
	if stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		plan.OriginalRunIDs = reverseOriginalMongoRunIDs(original)
	}
	if plan.NewRunIDs == nil {
		plan.NewRunIDs = []string{}
	}
	proof := mongoReverseStageSourceProof(fence.Intent, fenceSHA256, "")
	proof.Format = format
	plan.SourceSHA256, plan.Counts, rows, err = executionstorage.BindMySQLReverseStageRowsForFormat(format, proof.DigestBinding(plan.MongoSnapshotSHA256), rows)
	if err != nil {
		return zero, err
	}
	return MongoMySQLReverseStageInput{Plan: plan, Rows: rows}, nil
}

func reverseOriginalMongoFilter(name string, original executionstorage.MySQLMongoProjectSnapshot) bson.D {
	switch name {
	case runSnapshots:
		return reverseMongoRunFilter("_id", original, true)
	case runEntries, artifactChunks:
		return reverseMongoRunFilter("run_id", original, true)
	case artifactBlobs:
		return reverseMongoRunFilter("_id.run_id", original, true)
	case dispatchCommands, dispatchKeys:
		var keys bson.A
		for _, command := range original.Dispatches {
			keys = append(keys, dispatchID{ProjectID: original.Plan.ProjectID, Key: command.Key})
		}
		return bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: keys}}}}
	case issueDispatchReceipts:
		// The forward stage requires an empty native Issue receipt collection.
		return bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{}}}}}
	default:
		return bson.D{}
	}
}

func reverseOriginalMongoRunIDs(original executionstorage.MySQLMongoProjectSnapshot) []string {
	if original.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion &&
		original.Plan.Version != executionstorage.MySQLMongoSettledFamilyExportVersion {
		return []string{original.Plan.OriginalRunID}
	}
	ids := make([]string, 0, len(original.Roots))
	for _, root := range original.Roots {
		ids = append(ids, root.Root.Run.ID)
	}
	return ids
}

func reverseMongoRunFilter(field string, original executionstorage.MySQLMongoProjectSnapshot, include bool) bson.D {
	if original.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion &&
		original.Plan.Version != executionstorage.MySQLMongoSettledFamilyExportVersion {
		if include {
			return bson.D{{Key: field, Value: original.Plan.OriginalRunID}}
		}
		return bson.D{{Key: field, Value: bson.D{{Key: "$ne", Value: original.Plan.OriginalRunID}}}}
	}
	operator := "$nin"
	if include {
		operator = "$in"
	}
	return bson.D{{Key: field, Value: bson.D{{Key: operator, Value: reverseOriginalMongoRunIDs(original)}}}}
}

func proveMongoReverseOriginalNative(ctx context.Context, db *mongo.Database, original executionstorage.MySQLMongoProjectSnapshot,
	originalIssues map[string][]byte, nativeIssues *mongoReverseIssueHistory, originalName, want string,
) (projectDoc, bool, error) {
	var current projectDoc
	var project bson.Raw
	if err := db.Collection(projectEntries).FindOne(ctx, idFilter(original.Plan.ProjectID)).Decode(&project); err != nil {
		return current, false, err
	}
	if err := bson.Unmarshal(project, &current); err != nil {
		return current, false, err
	}
	// Keep the protected raw documents in the exact forward hash order. The
	// project precedes them, so name-only candidate repairs can reuse the tail.
	var tail bytes.Buffer
	writer := json.NewEncoder(&tail)
	for _, name := range mysqlMongoNativeProofCollections(original.Plan.Version) {
		if name == projectEntries {
			continue
		}
		if err := writer.Encode(name); err != nil {
			return current, false, err
		}
		if err := walkMongoReverseDocuments(ctx, db, name, reverseOriginalMongoFilter(name, original), func(raw bson.Raw) error {
			if name == issueEntries && originalIssues != nil {
				var err error
				raw, err = mongoReverseOriginalIssue(raw, originalIssues, nativeIssues)
				if err != nil {
					return err
				}
			}
			return writer.Encode([]byte(raw))
		}); err != nil {
			return current, false, err
		}
	}
	variants, err := mongoReverseOriginalProjectVariants(project, originalName)
	if err != nil {
		return current, false, err
	}
	for _, candidate := range variants {
		digest := sha256.New()
		writer := json.NewEncoder(digest)
		if err := writer.Encode(projectEntries); err != nil {
			return current, false, err
		}
		if err := writer.Encode([]byte(candidate.document)); err != nil {
			return current, false, err
		}
		digest.Write(tail.Bytes())
		if hex.EncodeToString(digest.Sum(nil)) == want {
			return current, candidate.nameChanged, nil
		}
	}
	return current, false, errors.New("MongoDB reverse export cannot prove the original native Run, anchors or project metadata from the committed stage digest")
}

type mongoReverseProjectVariant struct {
	document    bson.Raw
	nameChanged bool
}

func mongoReverseOriginalProjectVariants(project bson.Raw, originalName string) ([]mongoReverseProjectVariant, error) {
	variants := []mongoReverseProjectVariant{{document: project}}
	name, hasName := project.Lookup("name").StringValueOK()
	if _, err := project.LookupErr("name"); err == nil && !hasName {
		return nil, errors.New("MongoDB reverse project name must have its native string representation")
	}
	guard, hasGuard := project.Lookup("write_guard").AsInt64OK()
	if _, err := project.LookupErr("write_guard"); err == nil && (!hasGuard || guard <= 0) {
		return nil, errors.New("MongoDB reverse project lock guard has an invalid native value")
	}
	fields, err := project.Elements()
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(fields))
	for _, field := range fields {
		if seen[field.Key()] {
			return nil, errors.New("MongoDB reverse project contains duplicate BSON fields")
		}
		seen[field.Key()] = true
	}
	for _, omitGuard := range []bool{false, true} {
		if omitGuard && !hasGuard {
			continue
		}
		// Try the live name, an originally absent field, and the frozen
		// MySQL name. Every candidate must reproduce the original hash.
		for _, mode := range []string{"keep", "omit", "restore"} {
			if mode == "keep" && !omitGuard || mode != "keep" && !hasName || mode == "restore" && name == originalName {
				continue
			}
			var doc bson.D
			for _, field := range fields {
				switch {
				case field.Key() == "write_guard" && omitGuard:
				case field.Key() == "name" && mode == "omit":
				case field.Key() == "name" && mode == "restore":
					doc = append(doc, bson.E{Key: "name", Value: originalName})
				default:
					doc = append(doc, bson.E{Key: field.Key(), Value: field.Value()})
				}
			}
			raw, err := bson.Marshal(doc)
			if err != nil {
				return nil, err
			}
			variants = append(variants, mongoReverseProjectVariant{document: raw, nameChanged: mode != "keep"})
		}
	}
	return variants, nil
}

func mongoReverseOriginalProjectName(rows []executionstorage.MySQLReverseStageRow) (string, error) {
	for _, row := range rows {
		if row.Table == "projects" {
			value := row.Values[slices.Index(row.Columns, "name")]
			if value == nil {
				return "", nil
			}
			if name, ok := value.(string); ok {
				return name, nil
			}
			break
		}
	}
	return "", errors.New("MongoDB reverse export requires the exact original MySQL project name cell")
}

func patchMongoReverseProject(rows []executionstorage.MySQLReverseStageRow, project projectDoc) error {
	for i, row := range rows {
		if row.Table != "projects" {
			continue
		}
		cells := make(map[string]any, len(row.Columns))
		for i, field := range row.Columns {
			cells[field] = row.Values[i]
		}
		cells["name"] = project.Name
		// MySQL reads the column as authority, but its JSON payload also
		// contains name for persisted project settings and snapshot readers.
		payload, ok := cells["payload"].(json.RawMessage)
		var fields map[string]json.RawMessage
		if !ok || json.Unmarshal(payload, &fields) != nil || fields == nil {
			return errors.New("MongoDB reverse project name requires an exact original MySQL project payload")
		}
		fields["name"], _ = json.Marshal(project.Name)
		packed, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		cells["payload"] = json.RawMessage(packed)
		rows[i], err = executionstorage.NewMySQLReverseStageRow("projects", cells)
		return err
	}
	return errors.New("MongoDB reverse export requires the original MySQL project row")
}

func walkMongoReverseDocuments(ctx context.Context, db *mongo.Database, name string, filter bson.D,
	visit func(bson.Raw) error,
) error {
	cursor, err := db.Collection(name).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		if err := visit(cursor.Current); err != nil {
			return err
		}
	}
	return cursor.Err()
}

func requireMongoReverseFields(raw bson.Raw, record string, fields ...string) error {
	elements, err := raw.Elements()
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(elements))
	for _, element := range elements {
		key := element.Key()
		if seen[key] || !slices.Contains(fields, key) {
			return fmt.Errorf("MongoDB reverse export encountered an unsupported or duplicate %s field", record)
		}
		seen[key] = true
	}
	return nil
}

func mongoReverseDate(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}
