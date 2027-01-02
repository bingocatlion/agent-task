// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runCommandTable  = "mantis_execution_run_commands"
	runIDPrefix      = "run-sc-"
	commandActive    = "active"
	commandSealed    = "sealed"
	commandDeleted   = "deleted"
	commandAbandoned = "auto-abandoned"
	commandFamily    = "family-handoff"
	commandTimeout   = 12 * time.Second
	maxRunGraphBytes = 1 << 20
)

var (
	_ runstore.DispatchRegistry         = (*RunsRepo)(nil)
	_ runstore.KeyedDispatchLifecycle   = (*RunsRepo)(nil)
	_ runstore.KeyedDispatchIDAllocator = (*RunsRepo)(nil)
	_ runstore.Leases                   = (*RunsRepo)(nil)
	_ runstore.Decisions                = (*RunsRepo)(nil)

	dispatchKeyPattern     = regexp.MustCompile(`^[a-z0-9_-]{1,128}$`)
	issueRunKeyPattern     = regexp.MustCompile(`^issue:[0-9a-f]{64}$`)
	commandDigest          = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)
	ErrRunCommitUnknown    = errors.New("ScyllaDB run command commit is unknown")
	ErrRunGraphUnsupported = errors.New("ScyllaDB run command supports bounded graph snapshots and artifact metadata")
)

// RunsRepo owns an exact-key authority partition and verified read indexes.
// It does not implement scheduler or project/Runner admission.
type RunsRepo struct {
	packedAdmission            bool
	session                    *gocql.Session
	table, index, indexBuckets string
	runIndexBucketWrites       *closedReadCohort[runIndexPartition, struct{}]
	projectAutoQueue           string
	reportRuns                 *businessReportRunIndex
	nativeMRTracker            bool
	workflowReferences         *WorkflowsRepo
	families                   runFamilyAuthority
	familyHandoff              bool
	mySQLRunAliases            string
	mySQLRunPublications       string
	mySQLStageRows             string
	fixedAdmission             bool
	workerClaims               bool
	fixedWorkerLeases          bool
	nativeScripts              bool
	nativeCleanup              bool
	nativeApprovals            bool
	nativeCheckpoints          bool
	issueExecutionFence        bool
	issueDispatchEnabled       bool
	issueDeletionEnabled       bool
}

// OpenRunsRepo audits the preinstalled catalog without applying migrations.
func OpenRunsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*RunsRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution catalog requires explicit upgrade")
	}
	repo := versionedRunsRepo(session, keyspace, audit.Version)
	if hasBusinessReportRunCatalog(audit) {
		repo.reportRuns = newBusinessReportRunIndex(session, keyspace)
		repo.nativeMRTracker = hasNativeMRTrackerCatalogRelease(audit.History[audit.Version-1])
	}
	repo.packedAdmission = isPackedFixedAdmissionCatalogRelease(audit.History[audit.Version-1])
	if repo.packedAdmission {
		repo.runIndexBucketWrites = &closedReadCohort[runIndexPartition, struct{}]{window: 300 * time.Microsecond}
	}
	if repo.packedAdmission && repo.reportRuns != nil {
		repo.reportRuns.coalesceWindow = packedBusinessReportRunCoalesceWindow
	}
	if hasWorkflowReferenceCatalogRelease(audit.History[audit.Version-1]) {
		repo.workflowReferences = &WorkflowsRepo{session: session, authority: qualifiedTable(keyspace, workflowTable),
			references: workflowReferenceFence{
				session: session, table: qualifiedTable(keyspace, workflowReferenceFenceTable), headHints: &workflowReferenceHeadHints{},
			},
			referenceReads: closedReadCohort[string, workflowAuthorityRows]{serializePerKey: true}}
	}
	if hasRunFamilyCatalogRelease(audit.History[audit.Version-1]) {
		repo.families = runFamilyAuthority{session: session, table: qualifiedTable(keyspace, runFamilyTable)}
	}
	if hasRunFamilyChildrenRelease(audit.History[audit.Version-1]) {
		repo.families.children = qualifiedTable(keyspace, runFamilyChildrenTable)
		repo.families.workflows = repo.workflowReferences
	}
	if hasRunFamilyHandoffRelease(audit.History[audit.Version-1]) {
		repo.familyHandoff = true
		repo.families.requireSource = true
	}
	return repo, nil
}

func versionedRunsRepo(session *gocql.Session, keyspace string, version int) *RunsRepo {
	if version >= catalogRunIndexVersion {
		repo := runProjectionRepo(session, keyspace)
		repo.fixedAdmission = version >= catalogFixedAdmissionVersion
		repo.workerClaims = version >= catalogWorkerClaimVersion
		repo.fixedWorkerLeases = version >= catalogFixedWorkerLeaseVersion
		repo.nativeScripts = version >= catalogFixedWorkerLeaseVersion
		repo.nativeCleanup = version >= catalogNativeCleanupVersion
		repo.nativeApprovals = version >= catalogNativeApprovalVersion
		repo.nativeCheckpoints = version >= catalogNativeCheckpointVersion
		repo.issueExecutionFence = version >= catalogIssueExecutionVersion
		repo.issueDispatchEnabled = version >= catalogIssueDispatchVersion
		repo.issueDeletionEnabled = version >= catalogIssueDeletionVersion
		if version >= catalogProjectAutoVersion {
			repo.projectAutoQueue = qualifiedTable(keyspace, projectAutoQueueTable)
		}
		if version >= catalogMySQLRunHistoryVersion {
			repo.mySQLRunAliases = qualifiedTable(keyspace, mySQLRunAliasTable)
			repo.mySQLRunPublications = qualifiedTable(keyspace, mySQLRunPublicationTable)
		}
		if version >= catalogMySQLProjectStageVersion {
			repo.mySQLStageRows = qualifiedTable(keyspace, mySQLStageRowsTable)
		}
		return repo
	}
	return &RunsRepo{session: session, table: qualifiedTable(keyspace, runCommandTable)}
}

// RunIDForDispatch addresses the original command without a second lookup
// table. Length framing keeps keys from one project distinct from any other.
func RunIDForDispatch(projectID, dispatchKey string) (string, error) {
	if !dispatchKeyPattern.MatchString(dispatchKey) {
		return "", runstore.ErrRunDispatchRequired
	}
	return runIDForCommand(projectID, dispatchKey)
}

func runIDForCommand(projectID, dispatchKey string) (string, error) {
	if len(projectID) == 0 || len(projectID) > 191 || strings.TrimSpace(projectID) != projectID ||
		!utf8.ValidString(projectID) || !dispatchKeyPattern.MatchString(dispatchKey) && !issueRunKeyPattern.MatchString(dispatchKey) {
		return "", runstore.ErrRunDispatchRequired
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(projectID)))
	frame = append(frame, projectID...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(dispatchKey)))
	frame = append(frame, dispatchKey...)
	digest := sha256.Sum256(frame)
	return runIDPrefix + commandDigest.EncodeToString(digest[:]), nil
}

func commandAddress(runID string) (string, error) {
	address, ok := strings.CutPrefix(runID, runIDPrefix)
	if !ok || len(address) != commandDigest.EncodedLen(sha256.Size) {
		return "", runstore.ErrRunDispatchNotFound
	}
	digest, err := commandDigest.DecodeString(address)
	if err != nil || len(digest) != sha256.Size || commandDigest.EncodeToString(digest) != address {
		return "", runstore.ErrRunDispatchNotFound
	}
	return address, nil
}

type runCommand struct {
	address, projectID, key, fingerprint, state string
	version                                     int64
	operation                                   gocql.UUID
	serverNow                                   time.Time
	run                                         domain.Run
	fixedAdmission                              *fixedRunAdmissionEvidence
	workerClaim                                 *workerClaimEvidence
	workerTakeoverID, workerSurrenderID         gocql.UUID
	nativeScript                                *fixedNativeScriptEvidence
	nativeApproval                              *fixedNativeApprovalEvidence
	workspaceCleanup                            *fixedNativeCleanupEvidence
	nativeCheckpoint                            *nativeWorkspaceCheckpointEvidence
	issueDeletionID                             gocql.UUID
	autoAbandonedNS                             int64
	mySQLOrigin                                 *mySQLDispatchOrigin
}

func (r *RunsRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *RunsRepo) readCommand(ctx context.Context, address string) (runCommand, error) {
	return r.readCommandView(ctx, address, true)
}

func (r *RunsRepo) readCommandView(ctx context.Context, address string, graph bool) (runCommand, error) {
	if graph {
		return r.readCommandProjection(ctx, address, "run_payload")
	}
	return r.readCommandProjection(ctx, address, "")
}

func (r *RunsRepo) readCommandProjection(ctx context.Context, address, projection string) (runCommand, error) {
	return r.readCommandProjectionWithNative(ctx, address, projection, projection == "run_payload")
}

func (r *RunsRepo) readCommandProjectionWithNative(ctx context.Context, address, projection string, readNative bool) (runCommand, error) {
	return r.readCommandProjectionWithReplayPolicy(ctx, address, projection, readNative, false)
}

func (r *RunsRepo) hasReplayReadAlternate() bool {
	var first gocql.HostInformation
	alternate := false
	r.session.IterateHostPools(func(pool gocql.HostPoolInfo) bool {
		host := pool.Host()
		if !host.IsUp() || host.HostID() == "" || pool.GetConnectionCount() == 0 {
			return true
		}
		if first == nil {
			first = host
			return true
		}
		alternate = first.HostID() != host.HostID() &&
			(!first.ConnectAddress().Equal(host.ConnectAddress()) || first.Port() != host.Port())
		return !alternate
	})
	return alternate
}

func (r *RunsRepo) readCommandProjectionWithReplayPolicy(ctx context.Context, address, projection string,
	readNative, hedgeReplay bool,
) (runCommand, error) {
	command := runCommand{address: address}
	var payload, admission, workerClaim, nativeScript, workspaceCleanup, nativeApproval, nativeCheckpoint, origin []byte
	var millis, generation, deadline, workerDeadline, checkpointDeadline int64
	var status, owner string
	columns := `project_id, dispatch_key, fingerprint, command_state, command_version, operation_id,
		run_status, lease_owner, lease_generation, lease_until_ms, toUnixTimestamp(now())`
	bindings := []any{&command.projectID, &command.key, &command.fingerprint, &command.state, &command.version, &command.operation,
		&status, &owner, &generation, &deadline, &millis}
	if projection != "" {
		columns += ", " + projection
		bindings = append(bindings, &payload)
	}
	if r.fixedAdmission {
		columns += ", fixed_admission"
		bindings = append(bindings, &admission)
	}
	if r.workerClaims {
		columns += ", worker_claim, worker_claim_until_ms"
		bindings = append(bindings, &workerClaim, &workerDeadline)
	}
	if r.fixedWorkerLeases {
		columns += ", worker_takeover_id, worker_surrender_id"
		bindings = append(bindings, &command.workerTakeoverID, &command.workerSurrenderID)
	}
	if r.nativeScripts && readNative {
		columns += ", native_script"
		bindings = append(bindings, &nativeScript)
	}
	if r.nativeCleanup && readNative {
		columns += ", native_cleanup"
		bindings = append(bindings, &workspaceCleanup)
	}
	if r.nativeApprovals && readNative {
		columns += ", native_approval"
		bindings = append(bindings, &nativeApproval)
	}
	if r.nativeCheckpoints && readNative {
		columns += ", native_checkpoint, native_checkpoint_until_ms"
		bindings = append(bindings, &nativeCheckpoint, &checkpointDeadline)
	}
	if r.issueDeletionEnabled && readNative {
		columns += ", issue_deletion_id"
		bindings = append(bindings, &command.issueDeletionID)
	}
	if r.projectAutoQueue != "" {
		columns += ", project_auto_abandoned_ns"
		bindings = append(bindings, &command.autoAbandonedNS)
	}
	if r.mySQLRunAliases != "" {
		columns += ", mysql_dispatch_origin"
		bindings = append(bindings, &origin)
	}
	statement := `SELECT ` + columns + ` FROM ` + r.table + ` WHERE command_id = ?`
	query := r.query(ctx, statement, address).Consistency(gocql.LocalSerial)
	hedge := hedgeReplay && r.hasReplayReadAlternate()
	if hedge {
		// The delayed attempt uses the next local coordinator with the same
		// consistency. Both branches only read the same dispatch command.
		query.Idempotent(true).SetSpeculativeExecutionPolicy(&gocql.SimpleSpeculativeExecution{
			NumAttempts: 1, TimeoutDelay: 50 * time.Millisecond,
		})
	}
	err := query.Scan(bindings...)
	if hedge && errors.Is(err, gocql.ErrNoConnections) && ctx.Err() == nil {
		// The alternate can disappear after pool selection. The driver can
		// return that error before the original read, so retry without overlap.
		err = r.query(ctx, statement, address).Consistency(gocql.LocalSerial).Scan(bindings...)
	}
	if errors.Is(err, gocql.ErrNotFound) {
		return runCommand{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return runCommand{}, fmt.Errorf("read ScyllaDB run command: %w", err)
	}
	if command.state == commandFamily {
		return runCommand{}, ErrRunFamilyOwnsExecution
	}
	command.serverNow = time.UnixMilli(millis).UTC()
	if command.issueDeletionID != (gocql.UUID{}) && command.state != commandDeleted {
		return runCommand{}, errors.New("invalid ScyllaDB Issue deletion marker")
	}
	if len(origin) != 0 {
		command.mySQLOrigin, err = decodeMySQLDispatchOrigin(origin, command)
		if err != nil {
			return runCommand{}, err
		}
		if owner != "" || deadline != 0 || command.issueDeletionID != (gocql.UUID{}) ||
			command.workerTakeoverID != (gocql.UUID{}) || command.workerSurrenderID != (gocql.UUID{}) ||
			len(admission)+len(workerClaim)+len(nativeScript)+len(workspaceCleanup)+len(nativeApproval)+len(nativeCheckpoint) != 0 ||
			workerDeadline != 0 || checkpointDeadline != 0 {
			return runCommand{}, errMySQLRunImportInvalid
		}
	}
	id, idErr := command.publicRunID()
	if idErr != nil || command.version <= 0 || command.operation == (gocql.UUID{}) || millis <= 0 {
		return runCommand{}, errors.New("invalid ScyllaDB run command coordinates")
	}
	if generation < 0 || generation > math.MaxInt || deadline < 0 || (owner == "") != (deadline == 0) || owner != "" && generation == 0 {
		return runCommand{}, errors.New("invalid ScyllaDB authoritative run lease")
	}
	switch command.state {
	case commandSealed, commandAbandoned:
		if command.fingerprint != "" || len(payload) != 0 || deadline != 0 || generation != 0 || status != "" {
			return runCommand{}, errors.New("invalid ScyllaDB sealed run command")
		}
	case commandDeleted:
		if command.mySQLOrigin != nil {
			if status != "" || len(payload) != 0 || generation != 0 {
				return runCommand{}, errMySQLRunImportInvalid
			}
			command.run.ID = id
			break
		}
		fallthrough
	case commandActive:
		if command.mySQLOrigin != nil && !domain.TerminalRunStatus(status) {
			return runCommand{}, errMySQLRunImportInvalid
		}
		if command.fingerprint == "" && (command.mySQLOrigin == nil || !command.mySQLOrigin.Unkeyed) ||
			!validRunStatus(status) || command.state == commandDeleted && !domain.TerminalRunStatus(status) {
			return runCommand{}, errors.New("invalid ScyllaDB authoritative run snapshot")
		}
		if projection == "run_payload" || projection == "run_header" && command.state == commandActive {
			if len(payload) == 0 || len(payload) > maxRunGraphBytes || decodeRunGraph(payload, &command.run) != nil ||
				command.run.ID != id || command.run.ExecutionContext.RunID != id || command.run.ExecutionContext.ProjectID != command.projectID ||
				command.run.Revision <= 0 || command.run.Status != status || command.run.OwnerInstanceID != "" ||
				command.run.Generation != 0 || !command.run.LeaseUntil.IsZero() {
				return runCommand{}, errors.New("invalid ScyllaDB authoritative run projection")
			}
			if projection == "run_header" && !validDecodedRunHeader(command.run) {
				return runCommand{}, errors.New("invalid ScyllaDB authoritative run header")
			}
		} else {
			command.run = domain.Run{ID: id, Status: status}
		}
		command.run.OwnerInstanceID, command.run.Generation = owner, int(generation)
		if deadline > 0 {
			command.run.LeaseUntil = time.UnixMilli(deadline).UTC()
		}
	default:
		return runCommand{}, errors.New("invalid ScyllaDB run command state")
	}
	if command.state == commandAbandoned && (command.autoAbandonedNS <= 0 || command.autoAbandonedNS == math.MaxInt64 || len(admission) != 0) ||
		command.state != commandAbandoned && command.autoAbandonedNS != 0 {
		return runCommand{}, errors.New("invalid ScyllaDB abandoned project automatic dispatch marker")
	}
	if len(admission) > 0 {
		var err error
		command.fixedAdmission, err = decodeFixedRunAdmission(admission, command, projection != "")
		if err != nil {
			return runCommand{}, err
		}
	}
	if len(workerClaim) > 0 || workerDeadline != 0 {
		var err error
		command.workerClaim, err = decodeWorkerClaimEvidence(workerClaim, workerDeadline, command)
		if err != nil {
			return runCommand{}, err
		}
	}
	if r.fixedWorkerLeases {
		if err := validateFixedWorkerLeaseEvidence(command); err != nil {
			return runCommand{}, err
		}
	}
	if len(nativeApproval) > 0 {
		command.nativeApproval, err = decodeFixedNativeApproval(nativeApproval, command)
		if err != nil {
			return runCommand{}, err
		}
	}
	if len(nativeScript) > 0 {
		var err error
		command.nativeScript, err = decodeFixedNativeScriptEvidence(nativeScript, command, projection == "run_payload")
		if err != nil {
			return runCommand{}, err
		}
	}
	if command.nativeApproval != nil {
		if err := validateFixedNativeApproval(command, projection == "run_payload"); err != nil {
			return runCommand{}, err
		}
	}
	if len(workspaceCleanup) > 0 {
		command.workspaceCleanup, err = decodeFixedNativeCleanup(workspaceCleanup, command)
		if err != nil {
			return runCommand{}, err
		}
	}
	if len(nativeCheckpoint) != 0 || checkpointDeadline != 0 {
		command.nativeCheckpoint, err = decodeNativeWorkspaceCheckpoint(nativeCheckpoint, checkpointDeadline, command)
		if err != nil {
			return runCommand{}, err
		}
	}
	return command, nil
}

func (command runCommand) resolve(projectID, key, fingerprint string) (domain.Run, error) {
	if command.projectID != projectID || command.key != key {
		return domain.Run{}, errors.New("ScyllaDB run command scope mismatch")
	}
	if command.state == commandSealed {
		return domain.Run{}, runstore.ErrRunDispatchSealed
	}
	if command.state == commandAbandoned {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	if fingerprint != "" && fingerprint != command.fingerprint {
		return domain.Run{}, runstore.ErrRunDispatchConflict
	}
	return command.visibleRun()
}

func (command runCommand) visibleRun() (domain.Run, error) {
	if command.state == commandAbandoned {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	if command.state != commandActive {
		return domain.Run{}, runstore.ErrRunDispatchDeleted
	}
	return command.run, nil
}

func (r *RunsRepo) RunForDispatch(projectID, key, fingerprint string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	command, err := r.readDispatchCommand(ctx, projectID, key)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return r.replayFamilyDispatch(ctx, runstore.Dispatch{ProjectID: projectID, DispatchKey: key, Fingerprint: fingerprint}, "")
	}
	if err != nil {
		return domain.Run{}, err
	}
	return command.resolve(projectID, key, fingerprint)
}

func (r *RunsRepo) readDispatchCommand(ctx context.Context, projectID, key string) (runCommand, error) {
	return r.readDispatchCommandWithReplayPolicy(ctx, projectID, key, false)
}

func (r *RunsRepo) readDispatchCommandWithReplayPolicy(ctx context.Context, projectID, key string, hedgeReplay bool) (runCommand, error) {
	id, err := runIDForCommand(projectID, key)
	if err != nil {
		return runCommand{}, err
	}
	command, err := r.readCommandProjectionWithReplayPolicy(ctx, id[len(runIDPrefix):], "run_payload", true, hedgeReplay)
	if err != nil {
		return runCommand{}, err
	}
	return command, r.requireMySQLDispatchVisibility(ctx, command)
}

func (r *RunsRepo) SealRunDispatch(projectID, key string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	dispatch := runstore.Dispatch{ProjectID: projectID, DispatchKey: key}
	command, _, err := r.reserveCommand(ctx, dispatch, nil, nil)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		// An accepted dispatch already owns the key. Reconcile with its
		// authoritative family rather than trying to seal it as unused.
		return r.replayFamilyDispatch(ctx, dispatch, "")
	}
	if err != nil {
		return domain.Run{}, err
	}
	return command.resolve(projectID, key, "")
}

func (r *RunsRepo) RequiresDispatchKey() bool { return true }

func (r *RunsRepo) AllocateDispatchRunID(dispatch runstore.Dispatch) (string, error) {
	return RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
}

// CreateDispatchedRunContext expects the caller to authorize the project and
// the execution target. The adapter cannot derive admission across partitions.
func (r *RunsRepo) CreateDispatchedRunContext(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	if dispatch.Fingerprint == "" || len(dispatch.Fingerprint) > 191 || strings.TrimSpace(dispatch.Fingerprint) != dispatch.Fingerprint {
		return domain.Run{}, false, runstore.ErrRunDispatchRequired
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, created, err := r.reserveCommand(ctx, dispatch, &run, nil)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		stored, replayErr := r.replayFamilyDispatch(ctx, dispatch, "")
		return stored, false, replayErr
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	stored, err := command.resolve(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	return stored, created && err == nil, err
}

func (r *RunsRepo) reserveCommand(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence,
) (runCommand, bool, error) {
	return r.reserveCommandWithMiss(ctx, dispatch, proposed, admission, false, nil)
}

func (r *RunsRepo) reserveCommandWithMiss(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence, physicalMiss bool, acknowledgedInsert *fixedAdmissionInsert,
) (runCommand, bool, error) {
	if !dispatchKeyPattern.MatchString(dispatch.DispatchKey) ||
		r.issueExecutionFence && proposed != nil && (proposed.ExecutionContext.IssueID != "" || proposed.ExecutionContext.TaskID != "") {
		return runCommand{}, false, runstore.ErrRunDispatchRequired
	}
	return r.reserveAuthorizedCommandWithMiss(ctx, dispatch, proposed, admission, physicalMiss, acknowledgedInsert)
}

// reserveAuthorizedCommand is shared with the private Issue allocator after
// it has independently read the armed, matching Issue reservation.
func (r *RunsRepo) reserveAuthorizedCommand(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence,
) (runCommand, bool, error) {
	return r.reserveAuthorizedCommandWithMiss(ctx, dispatch, proposed, admission, false, nil)
}

func (r *RunsRepo) reserveAuthorizedCommandWithMiss(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence, physicalMiss bool, acknowledgedInsert *fixedAdmissionInsert,
) (runCommand, bool, error) {
	for range 4 {
		command, created, err := r.reserveAuthorizedCommandAttempt(ctx, dispatch, proposed, admission, 0, physicalMiss, acknowledgedInsert)
		if err != nil || command.state != commandAbandoned {
			return command, created, err
		}
		physicalMiss = false
	}
	return runCommand{}, false, ErrRunCommitUnknown
}

func (r *RunsRepo) reserveAuthorizedCommandOnce(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence, sealVersion int64,
) (runCommand, bool, error) {
	return r.reserveAuthorizedCommandAttempt(ctx, dispatch, proposed, admission, sealVersion, false, nil)
}

func (r *RunsRepo) reserveAuthorizedCommandAttempt(ctx context.Context, dispatch runstore.Dispatch, proposed *domain.Run,
	admission *fixedRunAdmissionEvidence, sealVersion int64, physicalMiss bool, acknowledgedInsert *fixedAdmissionInsert,
) (result runCommand, created bool, resultErr error) {
	mark := fixedAdmissionSubmitTimer(ctx)
	id, err := runIDForCommand(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		return runCommand{}, false, err
	}
	address := id[len(runIDPrefix):]
	var current runCommand
	var replaceAbandoned bool
	if !physicalMiss {
		current, err = r.readCommand(ctx, address)
		replaceAbandoned = err == nil && current.state == commandAbandoned
		if !replaceAbandoned && !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			if err == nil {
				err = r.requireMySQLDispatchVisibility(ctx, current)
			}
			return current, false, err
		}
	}
	mark("command_read")
	checkConcurrentCommand := physicalMiss
	defer func() {
		if checkConcurrentCommand && resultErr != nil {
			// The old extra read could have already observed a concurrent
			// winner. Keep its precedence over local/index preparation errors.
			observed, readErr := r.readCommand(ctx, address)
			if !errors.Is(readErr, runstore.ErrRunDispatchNotFound) {
				result, resultErr = observed, readErr
				if readErr == nil {
					resultErr = r.requireMySQLDispatchVisibility(ctx, observed)
				}
			}
		}
	}()
	operation, err := gocql.RandomUUID()
	if err != nil {
		return runCommand{}, false, err
	}
	next := runCommand{address: address, projectID: dispatch.ProjectID, key: dispatch.DispatchKey, fingerprint: dispatch.Fingerprint,
		state: commandSealed, version: 1, operation: operation}
	if replaceAbandoned {
		if current.version == math.MaxInt64 {
			return runCommand{}, false, ErrRunCommitUnknown
		}
		next.version = current.version + 1
	}
	if sealVersion != 0 && (proposed != nil || next.version != sealVersion) {
		return runCommand{}, false, errWorkflowReferenceStale
	}
	payload := []byte{}
	if proposed != nil {
		next.state = commandActive
		next.run, err = initialRunForAdmission(id, dispatch.ProjectID, *proposed, admission != nil && admission.Auto != nil)
		if err != nil {
			return runCommand{}, false, err
		}
		if admission != nil {
			if admission.Auto != nil && next.run.CreatedAt.UnixNano() <= current.autoAbandonedNS {
				next.run.CreatedAt = time.Unix(0, current.autoAbandonedNS+1).UTC()
				next.run.UpdatedAt = next.run.CreatedAt
			}
			next.fixedAdmission = admission
			next.run.Status, next.run.AdmissionState = "queued", FixedAdmissionQueued
			next.run.QueueEnteredAt = next.run.CreatedAt
		}
		payload, err = encodeRunGraph(next.run)
		if err != nil {
			return runCommand{}, false, err
		}
		// Return the same time and JSON representations as a later replay.
		next.run = domain.Run{}
		if err := decodeRunGraph(payload, &next.run); err != nil {
			return runCommand{}, false, err
		}
	}
	columns := "command_id, project_id, dispatch_key, fingerprint, command_state, command_version, operation_id, run_status, lease_owner, lease_generation, lease_until_ms, run_payload"
	bindings := "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?"
	values := []any{address, next.projectID, next.key, next.fingerprint, next.state, next.version,
		next.operation, next.run.Status, "", int64(0), int64(0), payload}
	mark("command_prepare")
	writeRunIndex := r.runIndexEnabled() && next.state == commandActive
	if writeRunIndex {
		header, err := encodeRunHeader(next.run)
		if err != nil {
			return runCommand{}, false, err
		}
		columns, bindings, values = columns+", run_header", bindings+", ?", append(values, header)
	}
	needsReference := r.workflowReferences != nil && proposed != nil && dispatchKeyPattern.MatchString(dispatch.DispatchKey)
	prepared, err := r.stageDispatchPrerequisites(ctx, next, writeRunIndex, needsReference, mark)
	if err != nil {
		return runCommand{}, false, err
	}
	if next.fixedAdmission != nil {
		if next.fixedAdmission.Auto != nil {
			if err := r.stageProjectAutoCandidate(ctx, next.run, next.key); err != nil {
				return runCommand{}, false, err
			}
		}
		encoded, err := encodeFixedRunAdmission(next.fixedAdmission)
		if err != nil {
			return runCommand{}, false, err
		}
		columns, bindings, values = columns+", fixed_admission", bindings+", ?", append(values, encoded)
	}
	query := "INSERT INTO " + r.table + " (" + columns + ") VALUES (" + bindings + ") IF NOT EXISTS"
	if replaceAbandoned {
		fields := strings.Split(columns, ", ")[1:]
		for i := range fields {
			fields[i] += " = ?"
		}
		query = "UPDATE " + r.table + " SET " + strings.Join(fields, ", ") + ", project_auto_abandoned_ns = null" +
			" WHERE command_id = ? IF command_version = ? AND command_state = ?"
		values = append(values[1:], address, current.version, commandAbandoned)
	}
	mark("command_bindings")
	var reference *runWorkflowReference
	if needsReference {
		if !r.parallelDispatchPrerequisites(next, writeRunIndex) {
			markTarget := fixedAdmissionSubmitTimer(ctx)
			prepared, err = r.prepareWorkflowRunReference(ctx, next)
			markTarget("command_workflow_target")
			if err != nil {
				return runCommand{}, false, err
			}
		}
		reference, err = r.reserveWorkflowRunReference(ctx, prepared)
		mark("command_workflow_reserve")
		if err != nil {
			return runCommand{}, false, err
		}
		if reference != nil && reference.receipt.settled {
			observed, err := r.readCommand(ctx, address)
			if err != nil || observed.version < reference.version {
				return runCommand{}, false, errors.Join(ErrRunCommitUnknown, err)
			}
			return observed, false, r.requireMySQLDispatchVisibility(ctx, observed)
		}
	}
	checkConcurrentCommand = false
	applied, err := r.cas(ctx, query, values...)
	mark("command_insert_cas")
	acknowledged := err == nil && applied && !replaceAbandoned
	if err != nil {
		if recovered := r.confirmOperation(ctx, next, err); recovered != nil {
			return runCommand{}, false, recovered
		}
		applied = true
	}
	if applied {
		if acknowledged && acknowledgedInsert != nil && r.packedAdmission && reference != nil {
			// The canonical command is durable. The submitter can publish
			// its queue offer while settling the already reserved reference.
			*acknowledgedInsert = fixedAdmissionInsert{command: next, reference: reference}
			return next, true, nil
		}
		err := r.settleWorkflowRunReference(ctx, reference, next)
		mark("command_workflow_settle")
		if err == nil && acknowledged && acknowledgedInsert != nil {
			// Only the direct INSERT acknowledgement proves this exact
			// snapshot. Recovery may have seen an intervening command.
			acknowledgedInsert.command = next
		}
		return next, true, err
	}
	current, err = r.readCommand(ctx, address)
	if err == nil {
		err = r.requireMySQLDispatchVisibility(ctx, current)
	}
	if err == nil {
		err = r.settleWorkflowRunReference(ctx, reference, current)
	}
	return current, false, err
}

func (r *RunsRepo) parallelDispatchPrerequisites(command runCommand, writeRunIndex bool) bool {
	return writeRunIndex && r.reportRuns != nil && r.packedAdmission && command.fixedAdmission != nil && command.fixedAdmission.Auto == nil
}

func (r *RunsRepo) stageDispatchPrerequisites(ctx context.Context, command runCommand, writeRunIndex, needsReference bool,
	mark func(string),
) (*preparedWorkflowRunReference, error) {
	if !needsReference || !r.parallelDispatchPrerequisites(command, writeRunIndex) {
		return nil, r.stageDispatchIndexes(ctx, command, writeRunIndex, mark)
	}
	// The workflow read has no side effects. Take its result only after both
	// indexes confirm, and reserve the reference with the same open-epoch CAS.
	type targetResult struct {
		reference *preparedWorkflowRunReference
		err       error
		elapsed   time.Duration
	}
	targetCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	target := make(chan targetResult, 1)
	go func() {
		started := time.Now()
		reference, err := r.prepareWorkflowRunReference(targetCtx, command)
		if err == nil && reference != nil && reference.epoch == 0 {
			fence := r.workflowReferences.references
			if !fence.headHints.contains(reference.partition) {
				// This probe only selects the later CAS. The reference
				// write still waits for both indexes.
				_, readErr := fence.readHead(targetCtx, reference.partition, gocql.LocalQuorum)
				reference.headAbsent = errors.Is(readErr, gocql.ErrNotFound)
			}
		}
		target <- targetResult{reference: reference, err: err, elapsed: time.Since(started)}
	}()
	if err := r.stageDispatchIndexes(ctx, command, writeRunIndex, mark); err != nil {
		return nil, err
	}
	result := <-target
	mark("command_workflow_target_join")
	if observe := fixedAdmissionSubmitObserver(ctx); observe != nil {
		observe("command_workflow_target", result.elapsed)
	}
	return result.reference, result.err
}

func (r *RunsRepo) stageDispatchIndexes(ctx context.Context, command runCommand, writeRunIndex bool, mark func(string)) error {
	if r.parallelDispatchPrerequisites(command, writeRunIndex) {
		// Each index stages an idempotent candidate. Neither makes a Run
		// visible without its command, which still waits for both writes.
		type indexResult struct {
			err     error
			elapsed time.Duration
		}
		indexed := make(chan indexResult, 1)
		started := time.Now()
		go func() {
			err := r.stageRunIndex(ctx, command)
			indexed <- indexResult{err: err, elapsed: time.Since(started)}
		}()
		reportErr := r.reportRuns.prepareCandidate(ctx, command.projectID, command.address)
		mark("command_report_index")
		runIndex := <-indexed
		mark("command_run_index_join")
		if observe := fixedAdmissionSubmitObserver(ctx); observe != nil {
			observe("command_run_index", runIndex.elapsed)
		}
		if runIndex.err != nil {
			return runIndex.err
		}
		return reportErr
	}
	if writeRunIndex {
		err := r.stageRunIndex(ctx, command)
		mark("command_run_index")
		if err != nil {
			return err
		}
	}
	if r.reportRuns != nil {
		err := r.reportRuns.prepareCandidate(ctx, command.projectID, command.address)
		mark("command_report_index")
		return err
	}
	return nil
}

func (r *RunsRepo) cas(ctx context.Context, statement string, values ...any) (bool, error) {
	return r.query(ctx, statement, values...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).Idempotent(false).MapScanCAS(make(map[string]any))
}

func (r *RunsRepo) confirmOperation(ctx context.Context, next runCommand, applyErr error) error {
	// A lost acknowledgement is never a reason to execute the LWT again.
	// A new serial read may resolve pending Paxos activity for this key.
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, err := r.readCommandView(proof, next.address, false)
	if err == nil && current.operation == next.operation && current.version == next.version && current.state == next.state {
		return nil
	}
	return errors.Join(ErrRunCommitUnknown, applyErr)
}

func deadlineMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func (r *RunsRepo) RunState(runID string) (domain.Run, bool) {
	run, err := r.ReadRunSnapshot(runID)
	return run, err == nil && run.ID != ""
}

func (r *RunsRepo) ReadRunSnapshot(runID string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	run, err := r.loadRun(ctx, runID)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return domain.Run{}, nil
	}
	return run, err
}

func (r *RunsRepo) loadRun(ctx context.Context, id string) (domain.Run, error) {
	if r.familyHandoff && validFamilyChildID(id) {
		run, err := r.loadFamilyChild(ctx, id)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return run, err
		}
	}
	command, err := r.readPublicRunCommand(ctx, id, "run_payload", true)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		source, receipt, err := r.readRunFamilyHandoff(ctx, id)
		if err != nil {
			return domain.Run{}, err
		}
		return r.readPublicFamilyRoot(ctx, source, receipt)
	}
	if err != nil {
		return domain.Run{}, err
	}
	return command.visibleRun()
}

func (r *RunsRepo) ReadRunStatus(ctx context.Context, id string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if r.familyHandoff && validFamilyChildID(id) {
		run, err := r.loadFamilyChild(ctx, id)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return run.Status, err == nil && run.ID != "", err
		}
	}
	command, err := r.readPublicRunCommand(ctx, id, "", false)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		run, err := r.loadRun(ctx, id)
		return run.Status, err == nil && run.ID != "", err
	}
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.state != commandActive {
		return "", false, nil
	}
	return command.run.Status, err == nil, err
}
