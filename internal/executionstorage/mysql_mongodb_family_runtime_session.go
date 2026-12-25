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
	APIAuthorizationSHA256  string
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

// MongoMySQLNativeFamilyAPIGrants limits mutations to execution dispatch,
// Runner transport and approval. Project and authorization catalogs are read-only.
func MongoMySQLNativeFamilyAPIGrants() map[string][]string {
	grants := make(map[string][]string, len(firstWriteSharedMutations)+3)
	for table, privileges := range firstWriteSharedMutations {
		grants[table] = slices.Clone(privileges)
	}
	grants["run_dispatch_keys"] = []string{"INSERT", "UPDATE"}
	grants["runners"] = []string{"INSERT", "UPDATE", "DELETE"}
	grants["run_asset_pins"] = []string{"INSERT", "UPDATE"}
	return grants
}

// VerifyMongoMySQLNativeFamilyRuntime checks the Worker login, its exact
// mutation profile, and both still-frozen sources before enabling execution.
func VerifyMongoMySQLNativeFamilyRuntime(ctx context.Context, db *sql.DB, intent MongoMySQLNativeFamilyRuntimeIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, error) {
	if intent.ProcessRole != "worker" {
		return MongoMySQLReverseHandoffReceipt{}, ErrMongoMySQLNativeFamilyRuntime
	}
	worker, _, err := verifyMongoMySQLNativeFamilyRuntime(ctx, db, intent, source)
	return worker, sanitizeMySQLReverseCandidateError(err)
}

func VerifyMongoMySQLNativeFamilyAPIRuntime(ctx context.Context, db *sql.DB, intent MongoMySQLNativeFamilyRuntimeIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, MongoMySQLNativeFamilyAPIAuthority, error) {
	if intent.ProcessRole != "api" || intent.APIAuthorizationSHA256 == "" {
		return MongoMySQLReverseHandoffReceipt{}, MongoMySQLNativeFamilyAPIAuthority{}, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	worker, api, err := verifyMongoMySQLNativeFamilyRuntime(ctx, db, intent, source)
	return worker, api, sanitizeMySQLReverseCandidateError(err)
}

func verifyMongoMySQLNativeFamilyRuntime(ctx context.Context, db *sql.DB, intent MongoMySQLNativeFamilyRuntimeIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, MongoMySQLNativeFamilyAPIAuthority, error) {
	var zero MongoMySQLReverseHandoffReceipt
	var noAPI MongoMySQLNativeFamilyAPIAuthority
	if db == nil || source == nil || strings.TrimSpace(intent.ProjectID) == "" ||
		!migrationDigestPattern.MatchString(intent.CandidateIdentitySHA256) || !migrationDigestPattern.MatchString(intent.AuthorizationSHA256) {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, noAPI, err
	}
	defer release()
	var candidate MySQLReverseCandidate
	var account string
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER()").
		Scan(&candidate.ServerUUID, &candidate.Database, &account); err != nil {
		return zero, noAPI, err
	}
	decision, found, err := readMongoMySQLReverseHandoffReceipt(ctx, conn)
	if err != nil || !found || !validMongoMySQLReverseHandoffReceipt(decision) || decision.Scope != mongoMySQLNativeFamilyHandoffScope ||
		!decision.RuntimeWriterAuthorized || decision.Source.ProjectID != intent.ProjectID ||
		decision.CandidateIdentitySHA256 != intent.CandidateIdentitySHA256 || mysqlReverseCandidateIdentity(candidate) != intent.CandidateIdentitySHA256 {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	digest, err := mysqlReverseReceiptSHA256(decision)
	if err != nil || digest != intent.AuthorizationSHA256 {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	stage, found, err := readMongoMySQLReverseCandidateReceipt(ctx, conn)
	if err != nil || !found || !mongoMySQLDecisionMatchesStage(decision, stage) {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	var api MongoMySQLNativeFamilyAPIAuthority
	var peers []string
	if intent.APIAuthorizationSHA256 != "" {
		found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, MongoMySQLNativeFamilyAPIAuthorityTable, &api)
		apiDigest, digestErr := mysqlReverseReceiptSHA256(api)
		if err != nil || digestErr != nil || !found || apiDigest != intent.APIAuthorizationSHA256 ||
			!validMongoMySQLNativeFamilyAPIBinding(api, decision, digest) {
			return zero, noAPI, ErrMongoMySQLNativeFamilyAPIAuthority
		}
		peers = []string{api.APIAccount, decision.RuntimeAccount}
	}
	if intent.ProcessRole == "worker" && decision.RuntimeAccount != account {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	if intent.ProcessRole == "api" && api.APIAccount != account {
		return zero, noAPI, ErrMongoMySQLNativeFamilyAPIAuthority
	}

	checkSession := func() error {
		grants, role := MongoMySQLNativeFamilyWorkerGrants(), "Worker"
		if intent.ProcessRole == "api" {
			grants, role = MongoMySQLNativeFamilyAPIGrants(), "API"
		}
		if err := checkMongoMySQLNativeFamilyRuntimeSession(ctx, conn, candidate, account, decision, grants, role, peers); err != nil {
			return err
		}
		if len(peers) != 0 {
			return CheckMongoMySQLNativeFamilyAPIBinding(ctx, conn, api)
		}
		return nil
	}
	if err := checkSession(); err != nil {
		return zero, noAPI, err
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
		return zero, noAPI, err
	}
	if !verified {
		return zero, noAPI, ErrMongoMySQLNativeFamilyRuntime
	}
	return decision, api, nil
}

func checkMongoMySQLNativeFamilyRuntimeSession(ctx context.Context, conn *sql.Conn, candidate MySQLReverseCandidate, account string,
	decision MongoMySQLReverseHandoffReceipt, required map[string][]string, role string, peers []string,
) error {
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
	}, peers...); err != nil {
		return err
	}
	if len(required) != 0 {
		return errors.New("MongoDB native family MySQL runtime is missing required " + role + " table privileges")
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

// CheckMongoMySQLNativeFamilyAPIBinding rechecks the API authorization at
// the point of use, including when a child approval is committed.
func CheckMongoMySQLNativeFamilyAPIBinding(ctx context.Context, conn mysqlReverseQueries, decision MongoMySQLNativeFamilyAPIAuthority) error {
	current := MongoMySQLNativeFamilyAPIAuthority{}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, MongoMySQLNativeFamilyAPIAuthorityTable, &current)
	if err != nil || !found || current != decision {
		return ErrMongoMySQLNativeFamilyAPIAuthority
	}
	return nil
}
