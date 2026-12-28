// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
)

const scyllaFamilyRuntimeAuthorityKind = "scylladb-mysql-combined-runtime-authority"

var ErrScyllaMySQLFamilyRuntimeAuthority = errors.New("MySQL combined runtime authority requires the exact verified history, applied return and locked TLS roles")

type ScyllaMySQLFamilyRuntimeIntent struct {
	RetainedHistorySHA256 string
	TLSIdentitySHA256     string
	APIAccount            string
	WorkerAccount         string
	CatalogTables         []string
}

type ScyllaMySQLFamilyRuntimeAuthority struct {
	Kind                    string    `json:"kind"`
	Version                 int       `json:"version"`
	CandidateIdentitySHA256 string    `json:"candidateIdentitySha256"`
	SourceFenceSHA256       string    `json:"sourceFenceSha256"`
	StageSHA256             string    `json:"stageSha256"`
	MaterializationSHA256   string    `json:"materializationSha256"`
	RetainedHistorySHA256   string    `json:"retainedHistorySha256"`
	GrantManifestSHA256     string    `json:"grantManifestSha256"`
	TLSIdentitySHA256       string    `json:"tlsIdentitySha256"`
	APIAccount              string    `json:"apiAccount"`
	WorkerAccount           string    `json:"workerAccount"`
	AuthorizedAt            time.Time `json:"authorizedAt"`
}

type ScyllaMySQLFamilyRuntimeGrants struct {
	Version int                             `json:"version"`
	API     ScyllaMySQLFirstWriteRoleGrants `json:"api"`
	Worker  ScyllaMySQLFirstWriteRoleGrants `json:"worker"`
}

// PlanScyllaMySQLFamilyRuntimeGrants includes Worker checkpoint writes and API
// cleanup of preferences revoked by Runner sharing. The journal is read-only.
func PlanScyllaMySQLFamilyRuntimeGrants(intent ScyllaMySQLFamilyRuntimeIntent, candidate MySQLReverseCandidate) (ScyllaMySQLFamilyRuntimeGrants, error) {
	if candidate.validate() != nil || !distinctScyllaFamilyRuntimeAccounts(candidate, intent.APIAccount, intent.WorkerAccount) {
		return ScyllaMySQLFamilyRuntimeGrants{}, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	return planScyllaMySQLFamilyRuntimeGrants(intent.CatalogTables, intent.APIAccount, intent.WorkerAccount)
}

func planScyllaMySQLFamilyRuntimeGrants(catalog []string, api, worker string) (ScyllaMySQLFamilyRuntimeGrants, error) {
	var plan ScyllaMySQLFamilyRuntimeGrants
	const runnerPreferences = "user_project_runner_prefs"
	if !catalogContainsFirstWriteTables(catalog) || !slices.Contains(catalog, runnerPreferences) {
		return plan, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	workerMutations := scyllaCheckpointWorkerMutations(catalog)
	if workerMutations == nil {
		return plan, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	apiMutations := maps.Clone(firstWriteAPIMutations)
	apiMutations[runnerPreferences] = []string{"DELETE"}
	tables := append(slices.Clone(catalog), mySQLExecutionReleaseHistory, ScyllaMySQLFamilyReturnRowsTable)
	for _, table := range catalog {
		if !scyllaMySQLBusinessTablePattern.MatchString(table) || strings.HasPrefix(table, "execution_") || table == mySQLExecutionReleaseHistory {
			return plan, ErrScyllaMySQLFamilyRuntimeAuthority
		}
	}
	slices.Sort(tables)
	plan.Version = 3
	plan.API = ScyllaMySQLFirstWriteRoleGrants{Role: "api", Account: api, TLS: "required"}
	plan.Worker = ScyllaMySQLFirstWriteRoleGrants{Role: "worker", Account: worker, TLS: "required"}
	for _, table := range slices.Compact(tables) {
		plan.API.Tables = append(plan.API.Tables, firstWriteTableGrant(table, apiMutations))
		plan.Worker.Tables = append(plan.Worker.Tables, firstWriteTableGrant(table, workerMutations))
	}
	return plan, nil
}

func distinctScyllaFamilyRuntimeAccounts(candidate MySQLReverseCandidate, api, worker string) bool {
	if !mysqlReverseCandidateAccount(api) || !mysqlReverseCandidateAccount(worker) {
		return false
	}
	apiUser, _, _ := strings.Cut(api, "@")
	workerUser, _, _ := strings.Cut(worker, "@")
	writerUser, _, _ := strings.Cut(candidate.WriterAccount, "@")
	readerUser, _, _ := strings.Cut(candidate.ReaderAccount, "@")
	return apiUser != workerUser && apiUser != writerUser && apiUser != readerUser && workerUser != writerUser && workerUser != readerUser
}

type scyllaFamilyRuntimeOperation struct {
	authorize bool
	candidate MySQLReverseCandidate
	grants    ScyllaMySQLFamilyRuntimeGrants
	receipt   ScyllaMySQLFamilyRuntimeAuthority
	history   ScyllaMySQLRetainedExecutionHistory
}

// ProcessScyllaMySQLFamilyRuntimeAuthority independently verifies or commits
// the terminal decision using the SQL 067 transaction and the same lock as
// rollback. Neither operation unlocks accounts or starts a runtime session.
func ProcessScyllaMySQLFamilyRuntimeAuthority(ctx context.Context, db *sql.DB, target ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, intent ScyllaMySQLFamilyRuntimeIntent, authorize bool, source ScyllaMySQLFamilyReturnSource,
) (ScyllaMySQLFamilyRuntimeAuthority, error) {
	var zero ScyllaMySQLFamilyRuntimeAuthority
	if source == nil || !migrationDigestPattern.MatchString(intent.RetainedHistorySHA256) || !migrationDigestPattern.MatchString(intent.TLSIdentitySHA256) {
		return zero, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	grants, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, target.Candidate)
	if err != nil {
		return zero, err
	}
	grantsSHA, err := mysqlReverseReceiptSHA256(grants)
	if err != nil {
		return zero, err
	}
	op := scyllaFamilyRuntimeOperation{authorize: authorize, candidate: target.Candidate, grants: grants,
		receipt: ScyllaMySQLFamilyRuntimeAuthority{Kind: scyllaFamilyRuntimeAuthorityKind, Version: 1,
			CandidateIdentitySHA256: mysqlReverseCandidateIdentity(target.Candidate), SourceFenceSHA256: target.FenceSHA256,
			StageSHA256: stageSHA, MaterializationSHA256: appliedSHA, RetainedHistorySHA256: intent.RetainedHistorySHA256,
			GrantManifestSHA256: grantsSHA, TLSIdentitySHA256: intent.TLSIdentitySHA256, APIAccount: intent.APIAccount, WorkerAccount: intent.WorkerAccount}}
	if _, err := processFamilyMaterialization(ctx, db, target, stageSHA, appliedSHA, ScyllaMySQLFamilyVerify,
		withScyllaMySQLRetainedHistory(source, &op.history), nil, &op); err != nil {
		return zero, err
	}
	return op.receipt, nil
}

func (op *scyllaFamilyRuntimeOperation) checkAccounts(ctx context.Context, q mysqlReverseQueries, candidate MySQLReverseCandidate) error {
	account := candidate.ReaderAccount
	if op.authorize {
		account = candidate.WriterAccount
	}
	journal := quoteMySQLReverseName(candidate.Database) + "." + quoteMySQLReverseName(ScyllaMySQLFamilyReturnRowsTable)
	if err := checkScyllaMySQLCandidateScope(ctx, q, candidate, account, op.authorize, func(_ string, privileges, object string) bool {
		return scyllaFirstWriteMetadataGrant(privileges, object) || op.authorize && object == journal && mysqlReverseCandidateInsertGrant(privileges)
	}); err != nil {
		return err
	}
	for _, role := range []ScyllaMySQLFirstWriteRoleGrants{op.grants.API, op.grants.Worker} {
		if err := checkScyllaFirstWriteRoleGrants(ctx, q, candidate.Database, role, false); err != nil {
			return err
		}
	}
	return nil
}

func (op *scyllaFamilyRuntimeOperation) record(ctx context.Context, tx *sql.Tx, current ScyllaMySQLFamilyRuntimeAuthority,
	rows []MySQLReverseStageRow, protected bool,
) (ScyllaMySQLFamilyRuntimeAuthority, error) {
	var zero ScyllaMySQLFamilyRuntimeAuthority
	history, err := verifyScyllaMySQLRetainedExecutionRows(ctx, tx, op.candidate, op.receipt.MaterializationSHA256, op.history, rows, protected)
	if err != nil {
		return zero, err
	}
	digest, err := mysqlReverseReceiptSHA256(history)
	if err != nil || digest != op.receipt.RetainedHistorySHA256 {
		return zero, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	want := op.receipt
	if current.Kind != "" {
		want.AuthorizedAt = current.AuthorizedAt
		if want != current {
			return zero, ErrScyllaMySQLFamilyRuntimeAuthority
		}
	} else {
		if !op.authorize {
			return zero, ErrScyllaMySQLFamilyRuntimeAuthority
		}
		// Rollback uses the very same slot and MySQL named lock. Older
		// binaries also refuse this distinct receipt as an unknown terminal.
		want.AuthorizedAt = time.Now().UTC().Truncate(time.Microsecond)
		if err := insertFamilyMaterializationReceipt(ctx, tx, 2, want); err != nil {
			return zero, err
		}
	}
	op.receipt = want
	return want, nil
}

func (authority ScyllaMySQLFamilyRuntimeAuthority) matches(applied ScyllaMySQLFamilyMaterializationReceipt) bool {
	digest, err := mysqlReverseReceiptSHA256(applied)
	return err == nil && authority.Kind == scyllaFamilyRuntimeAuthorityKind && authority.Version == 1 &&
		!authority.AuthorizedAt.IsZero() && !authority.AuthorizedAt.Before(applied.AppliedAt) &&
		authority.StageSHA256 == applied.StageSHA256 && authority.MaterializationSHA256 == digest &&
		migrationDigestPattern.MatchString(authority.CandidateIdentitySHA256) && migrationDigestPattern.MatchString(authority.SourceFenceSHA256) &&
		migrationDigestPattern.MatchString(authority.RetainedHistorySHA256) && migrationDigestPattern.MatchString(authority.GrantManifestSHA256) &&
		migrationDigestPattern.MatchString(authority.TLSIdentitySHA256) && distinctScyllaFamilyRuntimeAccounts(MySQLReverseCandidate{}, authority.APIAccount, authority.WorkerAccount)
}
