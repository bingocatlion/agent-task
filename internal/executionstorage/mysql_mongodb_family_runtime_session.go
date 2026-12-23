// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
)

var ErrMongoMySQLNativeFamilyRuntime = errors.New("MongoDB native family MySQL runtime requires the exact authorized Worker account, candidate and project")

type MongoMySQLNativeFamilyRuntimeIntent struct {
	ProjectID               string
	CandidateIdentitySHA256 string
	AuthorizationSHA256     string
	ProcessRole             string
}

// MongoMySQLNativeFamilyWorkerGrants lists mutation grants for a dedicated
// native-family Worker. The candidate schema is readable for release audits.
// Catalog, account, dispatch, and authorization management are separate.
func MongoMySQLNativeFamilyWorkerGrants() map[string][]string {
	grants := make(map[string][]string, len(firstWriteSharedMutations)+len(firstWriteWorkerMutations)+1)
	for _, profile := range []map[string][]string{firstWriteSharedMutations, firstWriteWorkerMutations} {
		for table, privileges := range profile {
			grants[table] = slices.Clone(privileges)
		}
	}
	grants[MongoMySQLLiveFamilyAttemptsTable] = []string{"INSERT"}
	return grants
}

// VerifyMongoMySQLNativeFamilyRuntime checks the dedicated Worker's own SQL
// session and both frozen sources before it may open its execution adapters.
// The legacy MySQL startup path continues to reject these candidates.
func VerifyMongoMySQLNativeFamilyRuntime(ctx context.Context, db *sql.DB, intent MongoMySQLNativeFamilyRuntimeIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, error) {
	receipt, err := verifyMongoMySQLNativeFamilyRuntime(ctx, db, intent, source)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func verifyMongoMySQLNativeFamilyRuntime(ctx context.Context, db *sql.DB, intent MongoMySQLNativeFamilyRuntimeIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, error) {
	var zero MongoMySQLReverseHandoffReceipt
	if db == nil || source == nil || strings.TrimSpace(intent.ProjectID) == "" || intent.ProcessRole != "worker" ||
		!migrationDigestPattern.MatchString(intent.CandidateIdentitySHA256) || !migrationDigestPattern.MatchString(intent.AuthorizationSHA256) {
		return zero, ErrMongoMySQLNativeFamilyRuntime
	}
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	var candidate MySQLReverseCandidate
	var account string
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER()").
		Scan(&candidate.ServerUUID, &candidate.Database, &account); err != nil {
		return zero, err
	}
	decision, found, err := readMongoMySQLReverseHandoffReceipt(ctx, conn)
	if err != nil {
		return zero, err
	}
	if !found || !validMongoMySQLReverseHandoffReceipt(decision) || decision.Scope != mongoMySQLNativeFamilyHandoffScope ||
		!decision.RuntimeWriterAuthorized || decision.RuntimeAccount != account || decision.Source.ProjectID != intent.ProjectID ||
		decision.CandidateIdentitySHA256 != intent.CandidateIdentitySHA256 || mysqlReverseCandidateIdentity(candidate) != intent.CandidateIdentitySHA256 {
		return zero, ErrMongoMySQLNativeFamilyRuntime
	}
	digest, err := mysqlReverseReceiptSHA256(decision)
	if err != nil || digest != intent.AuthorizationSHA256 {
		return zero, ErrMongoMySQLNativeFamilyRuntime
	}
	stage, found, err := readMongoMySQLReverseCandidateReceipt(ctx, conn)
	if err != nil || !found || !mongoMySQLDecisionMatchesStage(decision, stage) {
		return zero, ErrMongoMySQLNativeFamilyRuntime
	}
	checkSession := func() error {
		return checkMongoMySQLNativeFamilyRuntimeSession(ctx, conn, candidate, account, decision)
	}
	if err := checkSession(); err != nil {
		return zero, err
	}
	verified := false
	err = source(ctx, func(input MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		if verified || recheck == nil || input.Proof != stage.Source || input.MongoSnapshotSHA256 != stage.MongoSnapshotSHA256 ||
			mysqlReverseHash(input.OriginalServerUUID) != stage.OriginalMySQLServerSHA256 || !maps.Equal(input.Counts, stage.Counts) {
			return ErrMongoMySQLNativeFamilyRuntime
		}
		if err := checkSession(); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		verified = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !verified {
		return zero, ErrMongoMySQLNativeFamilyRuntime
	}
	return decision, nil
}

func checkMongoMySQLNativeFamilyRuntimeSession(ctx context.Context, conn *sql.Conn, candidate MySQLReverseCandidate, account string,
	decision MongoMySQLReverseHandoffReceipt,
) error {
	required := MongoMySQLNativeFamilyWorkerGrants()
	if err := checkMongoMySQLCandidateScope(ctx, conn, candidate, account, true, func(grant, privileges, object string) bool {
		if mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false) {
			return true
		}
		prefix := quoteMySQLReverseName(candidate.Database) + "."
		for table, expected := range required {
			if object != prefix+quoteMySQLReverseName(table) {
				continue
			}
			actual := strings.Split(privileges, ", ")
			slices.Sort(actual)
			slices.Sort(expected)
			if slices.Equal(actual, expected) {
				delete(required, table)
				return true
			}
		}
		return false
	}); err != nil {
		return err
	}
	if len(required) != 0 {
		return errors.New("MongoDB native family MySQL runtime is missing required Worker table privileges")
	}
	project := decision.Source.ProjectID
	var exactScope bool
	err := conn.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM projects)=1
		AND EXISTS (SELECT 1 FROM projects WHERE CAST(id AS BINARY)=?)
		AND NOT EXISTS (SELECT 1 FROM run_dispatch_keys WHERE NOT (CAST(project_id AS BINARY) <=> ?))
		AND NOT EXISTS (SELECT 1 FROM runs WHERE
		  NOT (CAST(JSON_UNQUOTE(JSON_EXTRACT(execution_context, '$.projectId')) AS BINARY) <=> ?)
		  AND (COALESCE(JSON_UNQUOTE(JSON_EXTRACT(execution_context, '$.projectId')), '') <> ''
		    OR status IS NULL OR status NOT IN ('succeeded', 'failed', 'cancelled')))
		AND EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()
		  AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB')`,
		project, project, project, MongoMySQLLiveFamilyAttemptsTable).Scan(&exactScope)
	if err != nil {
		return err
	}
	if !exactScope {
		return errors.New("MongoDB native family MySQL runtime has an inexact project or publication catalog")
	}
	if err := CheckMongoMySQLNativeFamilyRuntimeBinding(ctx, conn, decision); err != nil {
		return err
	}
	_, err = CheckMongoMySQLFamilyPublicationBinding(ctx, conn, project, decision.CandidateIdentitySHA256, decision.VerifiedStageSHA256)
	return err
}

// CheckMongoMySQLNativeFamilyRuntimeBinding fails an attached Worker write if
// its authorized handoff record has changed since startup.
func CheckMongoMySQLNativeFamilyRuntimeBinding(ctx context.Context, conn mysqlReverseQueries, decision MongoMySQLReverseHandoffReceipt) error {
	current, found, err := readMongoMySQLReverseHandoffReceipt(ctx, conn)
	if err != nil || !found || current != decision {
		return ErrMongoMySQLNativeFamilyRuntime
	}
	return nil
}
