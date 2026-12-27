// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	mySQLHandoffTable = "mantis_execution_mysql_handoff"
	mySQLHandoffKind  = "mysql-scylladb-project-handoff"
	mySQLHandoffScope = "isolated-settled-project-worker"
)

type MySQLScyllaHandoffAction string

const (
	AuthorizeMySQLScyllaHandoff MySQLScyllaHandoffAction = "migration-scylladb-authorize"
	AbortMySQLScyllaHandoff     MySQLScyllaHandoffAction = "migration-scylladb-abort"
)

type MySQLScyllaHandoffIntent struct {
	Stage               MySQLScyllaProjectMigration `json:"stage"`
	VerifiedStageSHA256 string                      `json:"verifiedStageSha256"`
	RuntimeRole         string                      `json:"runtimeRole"`
}

func (intent MySQLScyllaHandoffIntent) Validate() error {
	if err := intent.Stage.Validate(); err != nil {
		return err
	}
	if !validMySQLHistorySHA256(intent.VerifiedStageSHA256) || !mySQLStageRolePattern.MatchString(intent.RuntimeRole) {
		return errors.New("ScyllaDB handoff requires the exact verified stage SHA-256 and a separate Worker role")
	}
	return nil
}

func (intent MySQLScyllaHandoffIntent) validateDecision(state string) error {
	if intent.Stage.ReportHistory && state != "aborted" {
		return errors.New("ScyllaDB report history stage cannot authorize a runtime writer")
	}
	return nil
}

type MySQLScyllaHandoffReceipt struct {
	Kind                    string                      `json:"kind"`
	Version                 int                         `json:"version"`
	Scope                   string                      `json:"scope"`
	State                   string                      `json:"state"`
	Intent                  MySQLScyllaHandoffIntent    `json:"intent"`
	DecidedAt               time.Time                   `json:"decidedAt"`
	RuntimeWriterAuthorized bool                        `json:"runtimeWriterAuthorized"`
	ReportCutover           *MySQLScyllaReportAuthority `json:"reportCutover,omitempty"`
}

type mySQLScyllaHandoffRoles struct {
	runtime           string
	requireRuntime    bool
	retiredRuntime    bool
	returnAuditor     string
	returnRestorer    string
	restorerWritable  bool
	restoreInstalling bool
}

func hashMySQLScyllaReport(report any) (string, error) {
	body, err := json.Marshal(report)
	if err != nil {
		return "", err
	}
	return artifactDigest(append(body, '\n')), nil
}

func (intent MySQLScyllaHandoffIntent) sourceBinding() executionstorage.MySQLMongoHandoffSource {
	return executionstorage.MySQLMongoHandoffSource{
		ProjectID: intent.Stage.ProjectID, BatchID: intent.Stage.BatchID, IdentitySHA256: intent.Stage.SourceIdentitySHA256,
		ExportSHA256: intent.Stage.SourceSHA256, CandidateSHA256: intent.Stage.TargetIdentitySHA256,
	}
}

func (intent MySQLScyllaHandoffIntent) validateCandidate(candidate MySQLScyllaCandidate) error {
	if err := candidate.validate(); err != nil {
		return err
	}
	return intent.validateCandidateIdentity(candidate)
}

func (intent MySQLScyllaHandoffIntent) validateCandidateIdentity(candidate MySQLScyllaCandidate) error {
	if err := candidate.validateIdentity(); err != nil {
		return err
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	if slices.Contains([]string{candidate.Administrator.Username, candidate.Stager, candidate.Reader}, intent.RuntimeRole) {
		return errors.New("ScyllaDB handoff Worker role must be distinct from all migration roles")
	}
	return nil
}

// ApplyMySQLScyllaHandoff uses the existing DBA for one conditional INSERT
// into the dedicated terminal table. The independent reader checks the stage
// while the original MySQL instance is pinned to this candidate. Operators
// remove and drain the staging credentials before this command and separately
// provision the restricted runtime role after an authorization.
func ApplyMySQLScyllaHandoff(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	action MySQLScyllaHandoffAction, intent MySQLScyllaHandoffIntent,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaHandoffReceipt, error) {
	if err := intent.validateCandidate(candidate); err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	state := "authorized"
	switch action {
	case AuthorizeMySQLScyllaHandoff:
	case AbortMySQLScyllaHandoff:
		state = "aborted"
	default:
		return MySQLScyllaHandoffReceipt{}, errors.New("unknown ScyllaDB migration handoff action")
	}
	if err := intent.validateDecision(state); err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	defer target.close()
	receipt, err := target.checkHandoff(ctx, &intent, state)
	if err != nil || receipt.Kind != "" {
		return receipt, err
	}
	if openSource == nil {
		return MySQLScyllaHandoffReceipt{}, errors.New("a new ScyllaDB handoff decision requires the original fenced MySQL source")
	}
	source, err := openSource(ctx)
	if err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	if source == nil {
		return MySQLScyllaHandoffReceipt{}, errors.New("ScyllaDB handoff source opener returned no MySQL connection")
	}
	defer source.Close()
	commit := func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
		receipt, err = target.commitHandoff(ctx, intent, state, snapshot, checkSource)
		return err
	}
	if intent.Stage.ReportHistory {
		err = executionstorage.WithFrozenMySQLScyllaReportAbortSource(ctx, source, intent.sourceBinding(),
			MySQLScyllaReportExportHistory(true), commit)
	} else {
		err = executionstorage.WithMySQLMongoHandoffSourceWithIssueDispatch(ctx, source, intent.sourceBinding(), true, commit)
	}
	if err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	return receipt, nil
}

// VerifyMySQLScyllaHandoff reads a terminal decision and its immutable proof
// with the dedicated independent reader, including after runtime writes.
func VerifyMySQLScyllaHandoff(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent,
) (MySQLScyllaHandoffReceipt, error) {
	if err := intent.validateCandidate(candidate); err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return MySQLScyllaHandoffReceipt{}, err
	}
	defer target.close()
	receipt, err := target.checkHandoff(ctx, &intent, "")
	if err == nil && receipt.Kind == "" {
		err = errors.New("ScyllaDB handoff decision was not committed")
	}
	return receipt, err
}

func openMySQLScyllaHandoff(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword,
	identity string,
) (*mySQLScyllaTarget, error) {
	if err := candidate.validate(); err != nil {
		return nil, err
	}
	if readerPassword == "" {
		return nil, errors.New("ScyllaDB handoff requires independent reader credentials")
	}
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return nil, err
	}
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = candidate.Reader, readerPassword
	reader, err := OpenConnection(ctx, cfg)
	if err != nil {
		admin.Close()
		return nil, err
	}
	target := &mySQLScyllaTarget{candidate: candidate, admin: admin, identity: identity,
		runs: versionedRunsRepo(reader, cfg.Keyspace, catalogMySQLHandoffVersion)}
	if err := target.auditHandoff(ctx); err != nil {
		target.close()
		return nil, err
	}
	return target, nil
}

func (target *mySQLScyllaTarget) auditHandoff(ctx context.Context) error {
	audit, err := AuditCatalog(ctx, target.runs.session, target.candidate.Administrator.Keyspace)
	if err != nil || audit.Version != audit.TargetVersion || audit.Version < catalogMySQLHandoffVersion ||
		len(audit.Pending) != 0 {
		return errors.New("ScyllaDB handoff requires the complete audited execution handoff catalog")
	}
	return nil
}

func (target *mySQLScyllaTarget) handoffTable() string {
	return qualifiedTable(target.candidate.Administrator.Keyspace, mySQLHandoffTable)
}

func (target *mySQLScyllaTarget) readHandoff(ctx context.Context) (MySQLScyllaHandoffReceipt, error) {
	query := "SELECT receipt FROM " + target.handoffTable() + " WHERE scope=?"
	var raw []byte
	err := target.runs.query(ctx, query, mySQLHandoffScope).Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return MySQLScyllaHandoffReceipt{}, nil
	}
	var receipt MySQLScyllaHandoffReceipt
	if err != nil || len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &receipt) != nil ||
		!receipt.validDecision() ||
		receipt.Intent.Stage.TargetIdentitySHA256 != target.identity || receipt.Intent.validateCandidateIdentity(target.candidate) != nil {
		return MySQLScyllaHandoffReceipt{}, errors.New("ScyllaDB candidate has an invalid terminal handoff record")
	}
	if receipt.ReportCutover != nil {
		exact, err := json.Marshal(receipt)
		if err != nil || !bytes.Equal(raw, exact) {
			return MySQLScyllaHandoffReceipt{}, errors.New("ScyllaDB report handoff decision is not canonical")
		}
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) checkHandoff(ctx context.Context, want *MySQLScyllaHandoffIntent,
	state string,
) (MySQLScyllaHandoffReceipt, error) {
	var zero MySQLScyllaHandoffReceipt
	receipt, err := target.readHandoff(ctx)
	if err != nil {
		return zero, err
	}
	if receipt.Kind != "" {
		if want != nil && receipt.Intent != *want {
			return zero, errors.New("ScyllaDB candidate already has a different terminal handoff intent")
		}
		if receipt.State != state && state != "" {
			if receipt.RuntimeWriterAuthorized {
				return zero, errors.New("ScyllaDB candidate was authorized to write; source restoration requires reconciliation of candidate writes")
			}
			return zero, errors.New("ScyllaDB candidate handoff was aborted")
		}
	}
	target.handoff = &mySQLScyllaHandoffRoles{}
	if receipt.RuntimeWriterAuthorized {
		target.handoff.runtime = receipt.Intent.RuntimeRole
	}
	if err := target.checkHandoffIdentity(ctx); err != nil {
		return zero, err
	}
	if receipt.Kind != "" {
		if err := target.checkHandoffStage(ctx, receipt); err != nil {
			return zero, err
		}
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) checkHandoffStage(ctx context.Context, receipt MySQLScyllaHandoffReceipt) error {
	stage, _, _, err := target.checkStageReceipt(ctx, receipt.Intent)
	if err != nil || receipt.ReportCutover == nil {
		return err
	}
	return target.checkReportHandoffProof(ctx, stage, *receipt.ReportCutover)
}

func (target *mySQLScyllaTarget) checkStageReceipt(ctx context.Context, intent MySQLScyllaHandoffIntent) (
	MySQLScyllaProjectReceipt, []executionstorage.MySQLMongoProofRow, []byte, error,
) {
	stage, proof, manifest, err := target.readPublishedProof(ctx, intent.Stage)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, nil, nil, err
	}
	digest, err := hashMySQLScyllaReport(stage)
	if err != nil || stage.Kind == "" || digest != intent.VerifiedStageSHA256 {
		return MySQLScyllaProjectReceipt{}, nil, nil, errors.New("ScyllaDB handoff stage differs from the independently verified receipt SHA-256")
	}
	if err := target.verifyStageIssueDispatch(ctx, stage, proof); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, nil, err
	}
	return stage, proof, manifest, nil
}

func (target *mySQLScyllaTarget) checkHandoffIdentity(ctx context.Context) error {
	identity, err := target.checkIsolation(ctx)
	if err != nil {
		return err
	}
	if identity != target.identity {
		return errors.New("ScyllaDB handoff candidate identity differs from the approved digest")
	}
	return nil
}

func (target *mySQLScyllaTarget) checkDecisionOffline(ctx context.Context) error {
	tables, err := target.scyllaStageTables(ctx)
	if err != nil {
		return err
	}
	return target.checkHandoffOffline(ctx, "MySQL project handoff", tables)
}

func (target *mySQLScyllaTarget) checkHandoffOffline(ctx context.Context, feature string, tables []string) error {
	// Keep stale authorized statements and acknowledged logged batches from
	// racing the cross-partition readback. Scylla keeps a connection in its
	// client inventory until its pending CQL request gate has drained.
	var cache string
	if err := target.admin.QueryWithContext(ctx, "SELECT value FROM system.config WHERE name='permissions_validity_in_ms'").Scan(&cache); err != nil ||
		cache != "0" {
		return errors.New("ScyllaDB handoff requires the permission cache to be disabled")
	}
	if err := target.checkHandoffIdentity(ctx); err != nil {
		return err
	}
	return target.checkHandoffWriteDrain(ctx, feature, tables)
}

// The caller must establish the exact connection roles and physical identity
// before checking for outstanding writes.
func (target *mySQLScyllaTarget) checkHandoffWriteDrain(ctx context.Context, feature string, tables []string) error {
	var deferred gocql.UUID
	if err := target.admin.QueryWithContext(ctx, "SELECT id FROM system.batchlog LIMIT 1").Consistency(gocql.One).Scan(&deferred); !errors.Is(err, gocql.ErrNotFound) {
		return errors.New("ScyllaDB handoff could not confirm there are no pending logged batch writes")
	}
	if err := target.checkHandoffProposals(ctx, tables); err != nil {
		return err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	return db.requireExecutionOffline(ctx, feature)
}

func (target *mySQLScyllaTarget) checkHandoffProposals(ctx context.Context, names []string) error {
	// A transport timeout can leave an accepted LWT on a partition even
	// after the last writer connection has drained. Include unknown
	// partition keys so a later SERIAL read cannot publish such a write.
	keyspace := target.candidate.Administrator.Keyspace
	tables := make(map[gocql.UUID]bool, len(names))
	for _, name := range names {
		id, err := target.handoffTableID(ctx, keyspace, name)
		if err != nil {
			return errors.New("could not identify the ScyllaDB handoff tables before checking pending LWT")
		}
		tables[id] = true
	}
	const maxRows = mySQLStageMaxRows * 5
	query := "SELECT cf_id,proposal_ballot FROM system.paxos LIMIT ?"
	rows := target.admin.QueryWithContext(ctx, query, maxRows+1).Consistency(gocql.One).PageSize(128).Iter()
	count := 0
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		count++
		table, knownTable := row["cf_id"].(gocql.UUID)
		proposal, proposed := row["proposal_ballot"].(gocql.UUID)
		if !knownTable || tables[table] && proposed && proposal != (gocql.UUID{}) || count > maxRows {
			return errors.Join(errors.New("ScyllaDB handoff could not rule out an unfinished handoff LWT"), rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return errors.New("could not check pending ScyllaDB handoff LWT")
	}
	return nil
}

func (target *mySQLScyllaTarget) handoffTableID(ctx context.Context, keyspace, name string) (gocql.UUID, error) {
	var id gocql.UUID
	query := "SELECT id FROM system_schema.tables WHERE keyspace_name=? AND table_name=?"
	if err := target.admin.QueryWithContext(ctx, query, keyspace, name).Consistency(gocql.One).Scan(&id); err != nil || id == (gocql.UUID{}) {
		return gocql.UUID{}, errors.New("could not identify a ScyllaDB handoff table")
	}
	return id, nil
}

func (target *mySQLScyllaTarget) commitHandoff(ctx context.Context, intent MySQLScyllaHandoffIntent, state string,
	snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error,
) (MySQLScyllaHandoffReceipt, error) {
	var zero MySQLScyllaHandoffReceipt
	if err := intent.validateDecision(state); err != nil {
		return zero, err
	}
	existing, err := target.checkHandoff(ctx, &intent, state)
	if err != nil || existing.Kind != "" {
		return existing, err
	}
	if err := target.verifyOfflineHandoffProjection(ctx, intent, snapshot, checkSource); err != nil {
		return zero, err
	}
	receipt := MySQLScyllaHandoffReceipt{Kind: mySQLHandoffKind, Version: 1, Scope: mySQLHandoffScope,
		State: state, Intent: intent, DecidedAt: time.Now().UTC().Truncate(time.Millisecond),
		RuntimeWriterAuthorized: state == "authorized"}
	return target.publishHandoff(ctx, receipt)
}

func (target *mySQLScyllaTarget) publishHandoff(ctx context.Context, receipt MySQLScyllaHandoffReceipt) (MySQLScyllaHandoffReceipt, error) {
	var zero MySQLScyllaHandoffReceipt
	if !receipt.validDecision() {
		return zero, errors.New("ScyllaDB terminal handoff decision is invalid")
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return zero, err
	}
	query := "INSERT INTO " + target.handoffTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
	admin := versionedRunsRepo(target.admin, target.candidate.Administrator.Keyspace, catalogMySQLHandoffVersion)
	applied, err := admin.cas(ctx, query, mySQLHandoffScope, raw)
	if applied && err == nil {
		return receipt, nil
	}
	readback, stop := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer stop()
	winner, verifyErr := target.checkHandoff(readback, &receipt.Intent, receipt.State)
	if winner.Kind != "" && verifyErr == nil {
		if receipt.ReportCutover != nil && (winner.ReportCutover == nil || *winner.ReportCutover != *receipt.ReportCutover) {
			return zero, errors.New("ScyllaDB candidate already has a different report cutover authorization")
		}
		return winner, nil
	}
	if err == nil && verifyErr != nil {
		return zero, verifyErr
	}
	return zero, errors.Join(ErrRunCommitUnknown, verifyErr)
}

// verifyOfflineHandoffProjection is shared by the read-only preflight and
// the terminal decision. It verifies the frozen source and native rows on
// both sides of the candidate's drained-writer boundary.
func (target *mySQLScyllaTarget) verifyOfflineHandoffProjection(ctx context.Context, intent MySQLScyllaHandoffIntent,
	snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error,
) error {
	if err := target.checkDecisionOffline(ctx); err != nil {
		return err
	}
	stage, proof, savedManifest, err := target.checkStageReceipt(ctx, intent)
	if err != nil {
		return err
	}
	if !slices.EqualFunc(proof, snapshot.ProofRows, func(a, b executionstorage.MySQLMongoProofRow) bool {
		return a.Kind == b.Kind && a.ID == b.ID && bytes.Equal(a.Encoded, b.Encoded)
	}) || stage.Version != snapshot.Plan.Version || stage.Counts != snapshot.Plan.Counts || stage.OriginalRunID != snapshot.Plan.OriginalRunID {
		return errors.New("ScyllaDB staged proof differs from the original frozen export")
	}
	if err := target.verifyAnchors(ctx, intent.Stage.ProjectID, proof); err != nil {
		return err
	}
	manifest, native, err := target.digestNative(ctx, stage, proof)
	if err != nil {
		return err
	}
	expected, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(expected, savedManifest) || native != stage.NativeSHA256 {
		return errors.New("ScyllaDB native import history changed after staging")
	}
	if err := target.verifyHandoffProjection(ctx, intent.Stage, snapshot); err != nil {
		return err
	}
	if err := target.checkDecisionOffline(ctx); err != nil {
		return err
	}
	if err := checkSource(ctx); err != nil {
		return err
	}
	return nil
}
