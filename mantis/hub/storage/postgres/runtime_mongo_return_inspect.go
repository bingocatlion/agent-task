// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// InspectMongoReturnSource verifies and fingerprints the original frozen PostgreSQL writer.
func (s *Schema) InspectMongoReturnSource(ctx context.Context, expected storage.CutoverReturn, owner, expectedDigest string) (storage.MongoReturnSource, error) {
	var report storage.MongoReturnSource
	err := s.WithVerifiedMongoReturnSource(ctx, expected, owner, expectedDigest, func(_ context.Context, verified storage.MongoReturnSource) error {
		report = verified
		return nil
	})
	if err != nil {
		return storage.MongoReturnSource{}, err
	}
	return report, nil
}

type mongoReturnSnapshotKey struct{}

type mongoReturnSnapshot struct {
	schema   *Schema
	tx       pgx.Tx
	expected storage.CutoverReturn
	owner    string
	source   storage.MongoReturnSource
}

// WithVerifiedMongoReturnSource keeps the source frozen through a destination operation.
// The callback receives only the verified report and can be retried by the caller.
func (s *Schema) WithVerifiedMongoReturnSource(ctx context.Context, expected storage.CutoverReturn, owner, expectedDigest string,
	consume func(context.Context, storage.MongoReturnSource) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, expectedDigest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		return consume(s.mongoReturnSnapshotContext(ctx, tx, expected, owner, source), source)
	})
}

func (s *Schema) mongoReturnSnapshotContext(ctx context.Context, tx pgx.Tx, expected storage.CutoverReturn,
	owner string, source storage.MongoReturnSource) context.Context {
	scope := mongoReturnSnapshot{schema: s, tx: tx, expected: expected, owner: owner, source: source}
	return context.WithValue(ctx, mongoReturnSnapshotKey{}, scope)
}

func (s *Schema) withMongoReturnSnapshot(ctx context.Context, expected storage.CutoverReturn, owner, expectedDigest string,
	consume func(context.Context, pgx.Tx, storage.MongoReturnSource) error) error {
	// Read stage projections from the same authenticated snapshot during a combined verification.
	if scope, ok := ctx.Value(mongoReturnSnapshotKey{}).(mongoReturnSnapshot); ok {
		if scope.schema != s || scope.expected != expected || scope.owner != owner || expectedDigest != scope.source.SourceSHA256 {
			return claimFault("SOURCE_MISMATCH", "The MongoDB return stage does not match the verified PostgreSQL snapshot.")
		}
		return consume(ctx, scope.tx, scope.source)
	}
	return s.readMongoReturnSnapshot(ctx, expected, owner, expectedDigest, nil, consume)
}

// WithVerifiedSealedMongoReturnSource opens the same frozen business image after the source is irrevocably sealed.
func (s *Schema) WithVerifiedSealedMongoReturnSource(ctx context.Context, expected storage.CutoverReturn, owner string,
	seal storage.ReturnSeal, consume func(context.Context, storage.MongoReturnSource) error) error {
	return s.readMongoReturnSnapshot(ctx, expected, owner, seal.SourceSHA256, &seal, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		return consume(s.mongoReturnSnapshotContext(ctx, tx, expected, owner, source), source)
	})
}

func (s *Schema) readMongoReturnSnapshot(ctx context.Context, expected storage.CutoverReturn, owner, expectedDigest string,
	seal *storage.ReturnSeal, consume func(context.Context, pgx.Tx, storage.MongoReturnSource) error) error {
	if !identifier.MatchString(expected.Tenant) || !identifier.MatchString(expected.TargetID) ||
		!identifier.MatchString(expected.CutoverID) || expected.Epoch < 3 ||
		(expectedDigest != "" && (!storage.ValidSHA256(expectedDigest) || strings.ToLower(expectedDigest) != expectedDigest)) {
		return claimFault("VALIDATION", "Supply the tenant, original PostgreSQL target ID, return ID, frozen epoch and a valid expected digest if used.")
	}
	if len(owner) < 16 {
		return claimFault("FORBIDDEN", "The PostgreSQL tenant Owner is required to inspect the MongoDB return source.")
	}
	err := s.withGraphMaintenanceConnection(ctx, false, func(conn *pgx.Conn) error {
		return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			report, err := s.inspectMongoReturnSnapshot(ctx, tx, expected, owner, expectedDigest, seal)
			if err != nil {
				return err
			}
			if expectedDigest != "" && report.SourceSHA256 != expectedDigest {
				return claimFault("SOURCE_MISMATCH", "The PostgreSQL return source no longer matches the expected digest.")
			}
			return consume(ctx, tx, report)
		})
	})
	return cutoverDatabaseError(err)
}

func (s *Schema) inspectMongoReturnSnapshot(ctx context.Context, tx pgx.Tx, expected storage.CutoverReturn, owner, expectedDigest string,
	seal *storage.ReturnSeal) (storage.MongoReturnSource, error) {
	var report storage.MongoReturnSource
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return report, err
	}
	if status.Version != status.TargetVersion || status.Version < mongoReturnFreezeVersion {
		return report, claimFault("SOURCE_MISMATCH", "Apply the current PostgreSQL migrations before inspecting a MongoDB return.")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	if err != nil {
		return report, err
	}
	frozen := stage.PostgresReturn
	phase := "return-frozen"
	if seal != nil {
		phase = "return-sealed"
		if stage.ReturnSeal == nil || *stage.ReturnSeal != *seal {
			return report, claimFault("SOURCE_MISMATCH", "The live PostgreSQL return seal does not match the activation request.")
		}
	}
	if stage.Phase != phase || stage.MongoSeal == nil || stage.Activation == nil || stage.TargetID != expected.TargetID ||
		stage.Activation.TargetID != expected.TargetID || frozen == nil || frozen.TargetID != expected.TargetID ||
		frozen.Tenant != expected.Tenant || frozen.CutoverID != expected.CutoverID || frozen.Epoch != expected.Epoch {
		return report, claimFault("SOURCE_MISMATCH", "The PostgreSQL database does not match the original frozen MongoDB return source, operation and epoch.")
	}
	if err := authenticateFrozenRuntimeOwner(ctx, tx, expected.Tenant, owner); err != nil {
		return report, err
	}
	if err := requireTaskQuestionReturnSupport(ctx, tx, status.Version); err != nil {
		return report, err
	}
	if err := requireTaskLinkReturnSupport(ctx, tx, status.Version); err != nil {
		return report, err
	}
	if err := requireTaskHierarchyReturnSupport(ctx, tx, status.Version); err != nil {
		return report, err
	}
	if err := requireManagedConsoleReturnSupport(ctx, tx, status.Version); err != nil {
		return report, err
	}
	if err := requireDrainedReturnCutover(ctx, tx); err != nil {
		return report, err
	}
	keys, err := s.verifyCutoverContentKeys(ctx, tx, expected.Tenant)
	if err != nil {
		return report, err
	}
	graphs, err := graphSnapshotMembersWithProjects(ctx, tx, status.Version)
	if err != nil {
		return report, err
	}
	if err := s.verifyCutoverGraphMembers(ctx, graphs, keys); err != nil {
		return report, fmt.Errorf("cannot verify PostgreSQL return graph objects: %w", err)
	}
	report = storage.MongoReturnSource{Format: storage.MongoReturnSourceFormat, SchemaVersion: status.Version,
		PostgresReturn: *frozen, MongoSeal: *stage.MongoSeal, GraphObjects: len(graphs)}
	return fingerprintMongoReturnRows(ctx, tx, report, expectedDigest)
}

type mongoReturnRelationDigest struct {
	Name   string `json:"name"`
	Rows   int64  `json:"rows"`
	SHA256 string `json:"sha256"`
}

func fingerprintMongoReturnRows(ctx context.Context, tx pgx.Tx, report storage.MongoReturnSource, expectedDigest string) (storage.MongoReturnSource, error) {
	// Normalization is scoped to this read-only transaction. Byte order, rather
	// than the source's collation or heap order, defines the row sequence.
	if _, err := tx.Exec(ctx, `SELECT set_config('TimeZone','UTC',true), set_config('DateStyle','ISO, YMD',true),
		set_config('IntervalStyle','iso_8601',true), set_config('bytea_output','hex',true), set_config('extra_float_digits','3',true)`); err != nil {
		return report, err
	}
	var omitRunnerEvidence bool
	if report.SchemaVersion >= runnerTerminalEvidenceVersion {
		if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM mantis.runner_dispatches WHERE result_evidence_sha256 IS NOT NULL)`).
			Scan(&omitRunnerEvidence); err != nil {
			return report, err
		}
	}
	result, err := calculateMongoReturnFingerprint(ctx, tx, report, omitRunnerEvidence, false)
	if err != nil || report.SchemaVersion < runnerTerminalEvidenceVersion || expectedDigest == "" || result.SourceSHA256 == expectedDigest {
		return result, err
	}
	// Accept a pinned fingerprint produced before SQL 056 normalized its
	// schema metadata and absent Runner evidence.
	legacy, err := calculateMongoReturnFingerprint(ctx, tx, report, false, true)
	if err != nil || legacy.SourceSHA256 == expectedDigest {
		return legacy, err
	}
	return result, nil
}

func calculateMongoReturnFingerprint(ctx context.Context, tx pgx.Tx, report storage.MongoReturnSource, omitRunnerEvidence, legacyMetadata bool) (storage.MongoReturnSource, error) {
	names, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return report, err
	}
	whole := sha256.New()
	encoder := json.NewEncoder(whole)
	metadata := mongoReturnFingerprintMetadata(report)
	if omitRunnerEvidence {
		metadata.SchemaVersion = legacyRuleReceiptVersion
	}
	if report.SchemaVersion >= legacyRuleReceiptVersion {
		var hasReceipts bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.legacy_rule_publish_receipts)`).Scan(&hasReceipts); err != nil {
			return report, err
		}
		if !hasReceipts {
			names = slices.DeleteFunc(names, func(name string) bool { return name == "legacy_rule_publish_receipts" })
			if metadata.SchemaVersion == legacyRuleReceiptVersion || legacyMetadata {
				metadata.SchemaVersion = ruleCatalogReceiptVersion
			}
		}
	}
	if report.SchemaVersion >= ruleCatalogReceiptVersion {
		var hasReceipts bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.rule_catalog_receipts)`).Scan(&hasReceipts); err != nil {
			return report, err
		}
		if !hasReceipts {
			// An empty new relation cannot change the identity of an existing freeze.
			names = slices.DeleteFunc(names, func(name string) bool { return name == "rule_catalog_receipts" })
			if metadata.SchemaVersion == ruleCatalogReceiptVersion {
				metadata.SchemaVersion = mongoReturnFreezeVersion
			}
		}
	}
	if err := encoder.Encode(metadata); err != nil {
		return report, err
	}
	report.Rows = make(map[string]int64, len(names))
	for _, name := range names {
		relation, err := fingerprintMongoReturnRelation(ctx, tx, name, omitRunnerEvidence && name == "runner_dispatches")
		if err != nil {
			return report, err
		}
		if err := encoder.Encode(relation); err != nil {
			return report, err
		}
		report.Rows[name] = relation.Rows
	}
	report.SourceSHA256 = hex.EncodeToString(whole.Sum(nil))
	return report, nil
}

// Transfer metadata and optional fields on drained relations keep the original
// frozen business digest when the schema advances.
func mongoReturnFingerprintMetadata(report storage.MongoReturnSource) storage.MongoReturnSource {
	switch report.SchemaVersion {
	case mongoReturnSealVersion:
		report.SchemaVersion = mongoReturnFreezeVersion
	case runnerProgressObservationVersion, expiryBatchVersion:
		report.SchemaVersion = runnerTerminalEvidenceVersion
	}
	return report
}

func fingerprintMongoReturnRelation(ctx context.Context, tx pgx.Tx, name string, omitRunnerEvidence bool) (mongoReturnRelationDigest, error) {
	summary := mongoReturnRelationDigest{Name: name}
	relation := pgx.Identifier{"mantis", name}.Sanitize()
	record := `to_jsonb(source_row)`
	switch {
	case name == "project_events":
		// Expiry markers confirm in-flight workers and do not change exported project history.
		record = `(to_jsonb(source_row) - 'expiry_batch')`
	case omitRunnerEvidence:
		record = `(to_jsonb(source_row) - 'result_evidence_sha256')`
	}
	rows, err := tx.Query(ctx, `SELECT `+record+`::text COLLATE "C" FROM `+relation+` AS source_row ORDER BY 1`)
	if err != nil {
		return summary, err
	}
	defer rows.Close()
	digest := sha256.New()
	for rows.Next() {
		// PostgreSQL's JSON text escapes embedded newlines, so each line
		// contributes exactly one record to this relation's digest.
		_, _ = digest.Write(rows.RawValues()[0])
		_, _ = digest.Write([]byte("\n"))
		summary.Rows++
	}
	summary.SHA256 = hex.EncodeToString(digest.Sum(nil))
	return summary, rows.Err()
}
