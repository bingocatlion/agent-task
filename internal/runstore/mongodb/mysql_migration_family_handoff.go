// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MySQLMongoFamilyHandoffPreflightIntent struct {
	Handoff               MySQLMongoHandoffIntent `json:"handoff"`
	SourceReaderAccount   string                  `json:"sourceReaderAccount"`
	VerifiedLineageSHA256 string                  `json:"verifiedLineageSha256"`
}

type MySQLMongoFamilyHandoffPreflight struct {
	Kind                    string                                 `json:"kind"`
	Version                 int                                    `json:"version"`
	Intent                  MySQLMongoFamilyHandoffPreflightIntent `json:"intent"`
	SourceServerUUID        string                                 `json:"sourceServerUuid"`
	SourceBaselineSHA256    string                                 `json:"sourceBaselineSha256"`
	CandidateCatalogSHA256  string                                 `json:"candidateCatalogSha256"`
	RuntimeWriterAuthorized bool                                   `json:"runtimeWriterAuthorized"`
}

// VerifyMySQLMongoFamilyHandoffPreflight compares the original pinned source
// with the exact pristine candidate through both declared MongoDB principals.
// It publishes evidence without writing a handoff decision or granting a role.
func VerifyMySQLMongoFamilyHandoffPreflight(ctx context.Context, reader, writer *mongo.Database,
	intent MySQLMongoFamilyHandoffPreflightIntent, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoFamilyHandoffPreflight, error) {
	var zero MySQLMongoFamilyHandoffPreflight
	handoff := intent.Handoff
	if err := handoff.Validate(); err != nil {
		return zero, err
	}
	if handoff.FrozenInsightSHA256 != "" || !mongoMigrationSHA(intent.VerifiedLineageSHA256) || intent.SourceReaderAccount == "" || openSource == nil {
		return zero, errors.New("MongoDB family handoff preflight requires a dedicated MySQL reader and the exact independently verified v3 lineage SHA-256")
	}
	candidate := handoff.Candidate
	readTarget, err := openMySQLMongoCandidate(ctx, reader, candidate, false)
	if err != nil {
		return zero, err
	}
	writeTarget, err := openMySQLMongoCandidateWithAccount(ctx, writer, candidate, candidate.Stager,
		func(resource bson.Raw, action string) bool {
			return allowedMySQLMongoHandoffPrivilege(candidate, resource, action)
		})
	if err != nil {
		return zero, err
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("MongoDB family handoff preflight requires the authenticated original MySQL reader")
	}
	defer source.Close()
	sourceIntent := executionstorage.MySQLMongoHandoffSource{
		ProjectID: handoff.Stage.ProjectID, BatchID: handoff.Stage.BatchID, IdentitySHA256: handoff.Stage.SourceIdentitySHA256,
		ExportSHA256: handoff.Stage.SourceSHA256, CandidateSHA256: handoff.Stage.TargetIdentitySHA256,
	}
	var result MySQLMongoFamilyHandoffPreflight
	err = executionstorage.WithMySQLMongoFamilyHandoffBaseline(ctx, source, sourceIntent, intent.SourceReaderAccount,
		func(uuid string, snapshot executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			checkSource func(context.Context) error,
		) error {
			catalogSHA, err := verifyMySQLMongoFamilyHandoffCandidate(ctx, readTarget, writeTarget, intent, snapshot)
			if err != nil {
				return err
			}
			baselineSHA, err := hashMySQLMongoReport(baseline)
			if err != nil {
				return err
			}
			if err := checkSource(ctx); err != nil {
				return err
			}
			result = MySQLMongoFamilyHandoffPreflight{Kind: "mysql-mongodb-family-handoff-preflight", Version: 1,
				Intent: intent, SourceServerUUID: uuid, SourceBaselineSHA256: baselineSHA, CandidateCatalogSHA256: catalogSHA}
			return nil
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func verifyMySQLMongoFamilyHandoffCandidate(ctx context.Context, reader, writer mongoMigrationTarget,
	intent MySQLMongoFamilyHandoffPreflightIntent, source executionstorage.MySQLMongoProjectSnapshot,
) (string, error) {
	candidate := intent.Handoff.Candidate
	audit := func(target mongoMigrationTarget, journalWriter bool) (string, error) {
		if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, nil, false); err != nil {
			return "", err
		}
		if err := checkMySQLMongoFamilyPreflightAccount(ctx, target.execution, candidate, journalWriter); err != nil {
			return "", err
		}
		identity, err := IdentifyMySQLMongoCandidate(ctx, target.execution, candidate.JournalDatabase)
		if err != nil || identity != candidate.IdentitySHA256 || target.catalogVersion != schemaVersion {
			return "", errors.New("MongoDB family handoff preflight requires the exact complete candidate catalog identity")
		}
		inventory, err := inventoryMySQLMongoReverseCollections(ctx, target.execution, target.catalogVersion)
		if err != nil {
			return "", err
		}
		return hashMySQLMongoReport(inventory)
	}
	catalogSHA, err := audit(reader, false)
	if err != nil {
		return "", err
	}
	for _, role := range []struct {
		target mongoMigrationTarget
		writer bool
	}{{writer, true}, {reader, false}} {
		if err := readMySQLMongoFamilyPreflightStage(ctx, role.target, intent, source); err != nil {
			return "", err
		}
		digest, err := audit(role.target, role.writer)
		if err != nil {
			return "", err
		}
		if digest != catalogSHA {
			return "", errors.New("MongoDB family handoff preflight candidate catalog changed between the two logins")
		}
	}
	return catalogSHA, nil
}

func checkMySQLMongoFamilyPreflightAccount(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate, writer bool) error {
	if !writer {
		return checkMySQLMongoAccount(ctx, db, candidate.Reader, func(resource bson.Raw, action string) bool {
			return allowedMySQLMongoPrivilege(candidate, resource, action, false)
		})
	}
	canAppend := false
	err := checkMySQLMongoAccount(ctx, db, candidate.Stager, func(resource bson.Raw, action string) bool {
		allowed := allowedMySQLMongoHandoffPrivilege(candidate, resource, action)
		if allowed && action == "insert" {
			canAppend = true
		}
		return allowed
	})
	if err != nil {
		return err
	}
	if !canAppend {
		return errors.New("MongoDB family handoff preflight requires the dedicated append-only journal privilege")
	}
	return nil
}

func readMySQLMongoFamilyPreflightStage(ctx context.Context, target mongoMigrationTarget,
	intent MySQLMongoFamilyHandoffPreflightIntent, source executionstorage.MySQLMongoProjectSnapshot,
) error {
	_, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (struct{}, error) {
		var zero struct{}
		db := target.execution
		candidate := intent.Handoff.Candidate
		if err := checkMySQLMongoRuntimeStopped(tx, db); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoRuntimeFence(tx, db, candidate.IdentitySHA256, candidate.JournalDatabase); err != nil {
			return zero, err
		}
		if count, err := db.Collection(mysqlMongoRuntimeFence).CountDocuments(tx, bson.D{}, options.Count().SetLimit(2)); err != nil || count != 1 {
			return zero, errors.New("MongoDB family handoff preflight requires only the original runtime fence")
		}
		decision, err := readMySQLMongoHandoff(tx, target.journal)
		if err != nil || decision.Kind != "" {
			return zero, errors.New("MongoDB family handoff preflight requires a candidate without a handoff decision")
		}
		stage, err := validateMySQLMongoProjectReceipt(tx, target, intent.Handoff.Stage, true)
		if err != nil {
			return zero, err
		}
		stageSHA, err := hashMySQLMongoReport(stage.MySQLMongoProjectReceipt)
		if err != nil || stage.Version != executionstorage.MySQLMongoSettledFamilyExportVersion || stageSHA != intent.Handoff.VerifiedStageSHA256 ||
			!stage.matchesFrozenSourceHistory(source.Plan) || stage.OriginalRunID != source.Plan.OriginalRunID || stage.RootCount != source.Plan.Counts.RootRuns {
			return zero, errors.New("MongoDB family handoff preflight differs from the exact verified v3 stage and frozen source")
		}
		if err := verifyMySQLMongoAnchors(tx, db, source); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoDispatchReadback(tx, db, source); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoHandoffTargetScope(tx, db, source, target.catalogVersion); err != nil {
			return zero, err
		}
		lineage, err := verifyMySQLMongoFamilyLineage(tx, db, stage, stageSHA)
		if err != nil {
			return zero, err
		}
		lineageSHA, err := hashMySQLMongoReport(lineage)
		if err != nil || lineageSHA != intent.VerifiedLineageSHA256 {
			return zero, errors.New("MongoDB family handoff preflight differs from the exact independent lineage receipt")
		}
		return zero, nil
	})
	return err
}
