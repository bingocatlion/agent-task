// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MySQLMongoRuntimeIntent is supplied only to the bounded migration worker.
// The ordinary execution startup path always rejects the candidate namespace.
type MySQLMongoRuntimeIntent struct {
	JournalDatabase         string
	CandidateIdentitySHA256 string
	AuthorizationSHA256     string
}

func (intent MySQLMongoRuntimeIntent) Validate() error {
	if !validMigrationMongoDatabase(intent.JournalDatabase) || !mongoMigrationSHA(intent.CandidateIdentitySHA256) ||
		!mongoMigrationSHA(intent.AuthorizationSHA256) {
		return errors.New("MongoDB candidate runtime requires the exact journal database, candidate identity and authorization receipt SHA-256")
	}
	return nil
}

func checkMySQLMongoRuntimeStartup(ctx context.Context, db *mongo.Database, intent MySQLMongoRuntimeIntent, catalogVersion int) (mysqlMongoVerifiedStage, error) {
	var zero mysqlMongoVerifiedStage
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	db = executionDatabase(db)
	identity, err := IdentifyMySQLMongoCandidate(ctx, db, intent.JournalDatabase)
	if err != nil || identity != intent.CandidateIdentitySHA256 {
		return zero, errors.New("MongoDB candidate runtime identity differs from its configured SHA-256")
	}
	if _, err := mysqlMongoCollectionUUID(ctx, db, mysqlMongoRuntimeFence); err != nil {
		return zero, errors.New("MongoDB candidate runtime requires the preinstalled execution fence")
	}
	journalDB := executionDatabase(db.Client().Database(intent.JournalDatabase))
	names, err := journalDB.ListCollectionNames(ctx, bson.D{})
	if err != nil || !slices.Equal(names, []string{mysqlMongoJournal}) {
		return zero, errors.New("MongoDB candidate runtime requires a dedicated migration journal database")
	}
	target := mongoMigrationTarget{execution: db, journal: journalDB.Collection(mysqlMongoJournal)}
	type runtimeAuthorization struct {
		decision MySQLMongoHandoffReceipt
		stage    mysqlMongoVerifiedStage
	}
	authorization, err := transaction(ctx, db.Client(), func(ctx context.Context) (runtimeAuthorization, error) {
		if err := checkMySQLMongoRuntimeFence(ctx, db, identity, intent.JournalDatabase); err != nil {
			return runtimeAuthorization{}, err
		}
		if err := rejectMySQLMongoReverseFence(ctx, db); err != nil {
			return runtimeAuthorization{}, err
		}
		receipt, err := readMySQLMongoHandoff(ctx, target.journal)
		if err != nil {
			return runtimeAuthorization{}, err
		}
		candidate := receipt.Intent.Candidate
		if !receipt.RuntimeWriterAuthorized || candidate.IdentitySHA256 != identity || candidate.Database != db.Name() ||
			candidate.JournalDatabase != intent.JournalDatabase {
			return runtimeAuthorization{}, errors.New("MongoDB candidate runtime lacks an authorized handoff for its exact identity")
		}
		digest, err := hashMySQLMongoReport(receipt)
		if err != nil || digest != intent.AuthorizationSHA256 {
			return runtimeAuthorization{}, errors.New("MongoDB candidate runtime authorization differs from its configured SHA-256")
		}
		stage, err := verifyMySQLMongoHandoffStage(ctx, target, receipt.Intent, false)
		if err != nil {
			return runtimeAuthorization{}, err
		}
		if !receipt.matchesOriginalDeliveryStage(stage) {
			return runtimeAuthorization{}, errors.New("MongoDB handoff original delivery authority differs from its stage")
		}
		if receipt.OriginalDeliverySHA256 != "" {
			if err := verifyMySQLMongoMRRepositoryAnchors(ctx, db, stage.proof.history); err != nil {
				return runtimeAuthorization{}, err
			}
			digest, err := digestMySQLMongoOriginalRepositories(ctx, db, stage.MRRepositoryAnchorCount, nil)
			if err != nil || digest != receipt.NativeRepositoriesSHA256 {
				return runtimeAuthorization{}, errors.New("MongoDB runtime repository bytes differ from the authorized original delivery")
			}
		}
		return runtimeAuthorization{decision: receipt, stage: stage}, nil
	})
	if err != nil {
		return zero, err
	}
	collections, err := mysqlMongoCatalogCollections(catalogVersion)
	if err != nil {
		return zero, errors.New("could not verify the MongoDB candidate runtime execution catalog")
	}
	receipt := authorization.decision
	candidate := receipt.Intent.Candidate
	heartbeat := make(map[string]bool)
	if err := checkMySQLMongoAccount(ctx, db, receipt.Intent.RuntimeAccount, func(resource bson.Raw, action string) bool {
		database, _ := resource.Lookup("db").StringValueOK()
		collection, _ := resource.Lookup("collection").StringValueOK()
		if database == candidate.Database && collection == engineInstances {
			heartbeat[action] = true
		}
		if receipt.OriginalDeliverySHA256 != "" && database == candidate.Database &&
			slices.Contains([]string{repositoryEntries, mrDeliveryStates, issueDispatchReceipts}, collection) &&
			slices.Contains([]string{"insert", "update", "remove"}, action) {
			return false
		}
		return allowedMySQLMongoRuntimePrivilege(candidate, collections, resource, action)
	}); err != nil {
		return zero, err
	}
	if !heartbeat["insert"] || !heartbeat["update"] || !heartbeat["remove"] {
		return zero, errors.New("MongoDB candidate runtime lacks its exact Worker heartbeat privileges")
	}
	if err := checkMySQLMongoDecisionIsolation(ctx, db, receipt, true); err != nil {
		return zero, err
	}
	return authorization.stage, nil
}

func allowedMySQLMongoRuntimePrivilege(candidate MySQLMongoCandidate, collections map[string]bool, resource bson.Raw, action string) bool {
	if allowedMySQLMongoPrivilege(candidate, resource, action, false) {
		return true
	}
	database, _ := resource.Lookup("db").StringValueOK()
	collection, _ := resource.Lookup("collection").StringValueOK()
	if database != candidate.Database || !collections[collection] || collection == schemaHistory || mysqlMongoIssueDispatchCollection(collection) {
		return false
	}
	switch action {
	case "insert", "update", "remove":
		return true
	default:
		return false
	}
}
