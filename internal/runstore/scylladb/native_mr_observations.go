// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

var (
	errNativeMRUnavailable = apperr.New(apperr.Unavailable, "项目缺少可核验的原生 MR 证据").
				With("code", "native_mr_evidence_unavailable")
	errNativeMRChanged = apperr.New(apperr.Conflict, "MR 观测或原始归属已变化").
				With("code", "native_mr_observation_changed")
)

type NativeMRObservationsRepo struct {
	native       *BusinessNativeIssueEvidenceRepo
	repositories *RepositoriesRepo
	artifacts    *ArtifactsRepo
	session      *gocql.Session
	table        string
	trackerTable string
}

// NativeMRObservationRefreshAge is the maximum age of a nonterminal provider observation.
const NativeMRObservationRefreshAge = 5 * time.Minute

func OpenNativeMRObservationsRepo(ctx context.Context, session *gocql.Session, keyspace string,
	native *BusinessNativeIssueEvidenceRepo, repositories *RepositoriesRepo, artifacts *ArtifactsRepo,
) (*NativeMRObservationsRepo, error) {
	if native == nil || native.issues == nil || native.issues.accounts == nil || native.runs == nil || repositories == nil ||
		repositories.projects == nil || artifacts == nil || artifacts.runs == nil || native.runs.session != session ||
		repositories.session != session || artifacts.runs.session != session || native.runs.table != qualifiedTable(keyspace, runCommandTable) ||
		artifacts.runs.table != native.runs.table || artifacts.blobs != qualifiedTable(keyspace, artifactBlobTable) ||
		artifacts.chunks != qualifiedTable(keyspace, artifactChunkTable) || repositories.projects.projects != qualifiedTable(keyspace, projectTable) ||
		repositories.directory != qualifiedTable(keyspace, repositoryDirectoryTable) {
		return nil, errNativeMRUnavailable
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || audit.Version != audit.TargetVersion || audit.Version < 1 || audit.Version != len(audit.History) ||
		!hasNativeMRObservationsCatalogRelease(audit.History[audit.Version-1]) {
		return nil, errors.Join(errNativeMRUnavailable, err)
	}
	repo := &NativeMRObservationsRepo{native: native, repositories: repositories, artifacts: artifacts, session: session,
		table: qualifiedTable(keyspace, nativeMRObservationTable)}
	if hasNativeMRTrackerCatalogRelease(audit.History[audit.Version-1]) {
		repo.trackerTable = qualifiedTable(keyspace, nativeMRTrackerTable)
	}
	return repo, nil
}

func (r *NativeMRObservationsRepo) TrackerWitnessAvailable() bool {
	return r != nil && r.trackerTable != ""
}

type nativeMRReceipt struct {
	Binding             nativeMRBinding
	State               string
	CheckedNS, MergedNS int64
}

type nativeMRObservationRow struct {
	receipt   nativeMRReceipt
	revision  int64
	operation gocql.UUID
	digest    string
}

func (b nativeMRBinding) valid() bool {
	o := b.Origin
	_, runErr := commandAddress(o.Run.RunID)
	project, iid, canonical, ok := domain.ParseDeliveryMRURL(o.URL)
	return runErr == nil && validProjectID(o.Run.ProjectID) && validProjectID(o.Run.IssueID) &&
		validProjectID(o.Run.DispatchKey) && validProjectID(o.Repository) && validProjectID(o.Task) &&
		ok && project == o.ProviderProject && iid == o.IID && canonical == o.URL &&
		nativeMRProviderRemote(o.ProviderProject) == o.Remote && strings.HasPrefix(o.Remote, "https://") &&
		domain.ValidGitBranchName(o.Target) && domain.ValidGitBranchName(o.Work) && o.Target != o.Work &&
		o.RepositoryScope != (gocql.UUID{}) && b.RepositoryOperation != (gocql.UUID{}) && b.RepositoryVersion > 0 &&
		b.IssueRevision > 0 && b.IssueOperation != (gocql.UUID{}) && b.RunVersion > 0 && b.RunOperation != (gocql.UUID{}) &&
		b.DispatchOperation != (gocql.UUID{}) && b.Approval != (gocql.UUID{}) && b.ProjectVersion > 0 && b.ProjectOperation != (gocql.UUID{}) &&
		b.ActorVersion > 0 && b.ActorOperation != (gocql.UUID{}) && b.RunCreatedNS > 0 && validProjectID(b.ArtifactID) &&
		b.ArtifactDigest != "" && canonicalSHA256(b.ArtifactDigest) == b.ArtifactDigest && b.RegisteredBy > 0 && b.RegisteredBy <= maxAccountID
}

func (p nativeMRReceipt) valid() bool {
	switch p.State {
	case "opened", "reopened", "closed":
		return p.Binding.valid() && p.CheckedNS >= p.Binding.RunCreatedNS && p.MergedNS == 0
	case "merged":
		return p.Binding.valid() && p.MergedNS >= p.Binding.RunCreatedNS && p.MergedNS <= p.CheckedNS
	default:
		return false
	}
}

func (r *NativeMRObservationsRepo) readReceipt(ctx context.Context, origin nativeMROrigin) (nativeMRObservationRow, error) {
	var row nativeMRObservationRow
	var checked int64
	var payload []byte
	query := "SELECT revision,operation_id,checked_ns,receipt,receipt_sha256 FROM " + r.table + " WHERE provider_project=? AND review_iid=?"
	err := assignmentRead(r.session, ctx, query, origin.ProviderProject, int64(origin.IID)).
		Scan(&row.revision, &row.operation, &checked, &payload, &row.digest)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil || row.revision < 1 || row.operation == (gocql.UUID{}) || len(payload) > 8192 ||
		json.Unmarshal(payload, &row.receipt) != nil || artifactDigest(payload) != row.digest ||
		!row.receipt.valid() || row.receipt.CheckedNS != checked || row.receipt.Binding.Origin.ProviderProject != origin.ProviderProject ||
		row.receipt.Binding.Origin.IID != origin.IID {
		return nativeMRObservationRow{}, errors.Join(errNativeMRUnavailable, err)
	}
	canonical, err := json.Marshal(row.receipt)
	if err != nil || !bytes.Equal(canonical, payload) {
		return nativeMRObservationRow{}, errNativeMRUnavailable
	}
	return row, nil
}

// NativeMRPoll is an opaque registration verified from the original settled
// run. Only a trusted provider poller supplies observed state and time.
type NativeMRPoll struct {
	binding  nativeMRBinding
	previous nativeMRObservationRow
}

func (p NativeMRPoll) Claim() deliverystore.PollClaim {
	o := p.binding.Origin
	row := domain.MRDeliveryState{MRProject: o.ProviderProject, MRIID: o.IID, MRURL: o.URL, IssueID: o.Run.IssueID, RegisteredBy: p.binding.RegisteredBy}
	if p.previous.revision > 0 {
		row.State, row.TargetBranch = p.previous.receipt.State, o.Target
		row.CheckedAt = time.Unix(0, p.previous.receipt.CheckedNS).UTC()
		if p.previous.receipt.MergedNS > 0 {
			row.MergedAt = time.Unix(0, p.previous.receipt.MergedNS).UTC()
		}
	}
	return deliverystore.PollClaim{Row: row, ProjectID: o.Run.ProjectID, RepositoryID: o.Repository, RunID: o.Run.RunID, WorkBranch: o.Work}
}

func (p NativeMRPoll) Remote() string { return p.binding.Origin.Remote }

func (r *NativeMRObservationsRepo) PrepareNativeMRPoll(ctx context.Context, run NativeMRRun) (NativeMRPoll, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	binding, err := r.readBinding(ctx, run, true)
	if err != nil {
		return NativeMRPoll{}, err
	}
	previous, err := r.readReceipt(ctx, binding.binding.Origin)
	if err != nil {
		return NativeMRPoll{}, nativeMRProofFailure("receipt_read", err)
	}
	if previous.revision > 0 && previous.receipt.Binding.Origin != binding.binding.Origin {
		return NativeMRPoll{}, errNativeMRChanged
	}
	if err := r.revalidateBinding(ctx, binding, true); err != nil {
		return NativeMRPoll{}, err
	}
	return NativeMRPoll{binding: binding.binding, previous: previous}, nil
}

func (r *NativeMRObservationsRepo) RecordNativeMRObservation(ctx context.Context, poll NativeMRPoll, remote, observedSource string,
	observation deliverystore.MRObservation,
) error {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	binding := poll.binding
	if !binding.valid() || remote != binding.Origin.Remote || observedSource != binding.Origin.Work || observation.Target != binding.Origin.Target ||
		observation.Check != (deliverystore.MainlineCheck{}) || !validInsightTime(observation.CheckedAt) ||
		!observation.MergedAt.IsZero() && !validInsightTime(observation.MergedAt) {
		return errNativeMRUnavailable
	}
	receipt := nativeMRReceipt{Binding: binding, State: observation.State, CheckedNS: observation.CheckedAt.UnixNano()}
	if !observation.MergedAt.IsZero() {
		receipt.MergedNS = observation.MergedAt.UnixNano()
	}
	if !receipt.valid() {
		return errNativeMRUnavailable
	}
	before, err := r.readBinding(ctx, binding.Origin.Run, true)
	if err != nil || before.binding != binding {
		return errors.Join(errNativeMRChanged, err)
	}
	if err := r.writeReceipt(ctx, poll.previous, receipt); err != nil {
		return err
	}
	// A racing external change cannot cause a stale receipt to be credited.
	// Retain it under its original key and require a fresh authorized poll.
	return r.revalidateBinding(ctx, before, true)
}

func (r *NativeMRObservationsRepo) writeReceipt(ctx context.Context, previous nativeMRObservationRow, receipt nativeMRReceipt) error {
	o := receipt.Binding.Origin
	if previous.revision == math.MaxInt64 || previous.revision > 0 &&
		(previous.receipt.Binding.Origin != o || receipt.CheckedNS <= previous.receipt.CheckedNS ||
			previous.receipt.State == "merged" && (receipt.State != "merged" || previous.receipt.MergedNS != receipt.MergedNS)) {
		if receipt == previous.receipt {
			return nil
		}
		return errNativeMRChanged
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errNativeMRUnavailable
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return errNativeMRUnavailable
	}
	digest := artifactDigest(raw)
	var applied bool
	if previous.revision == 0 {
		query := "INSERT INTO " + r.table +
			" (provider_project,review_iid,revision,operation_id,checked_ns,receipt,receipt_sha256) VALUES (?,?,1,?,?,?,?) IF NOT EXISTS"
		applied, err = assignmentCAS(r.session, ctx, query, o.ProviderProject, int64(o.IID), op, receipt.CheckedNS, raw, digest)
	} else {
		query := "UPDATE " + r.table +
			" SET revision=?,operation_id=?,checked_ns=?,receipt=?,receipt_sha256=? WHERE provider_project=? AND review_iid=?" +
			" IF revision=? AND operation_id=? AND receipt_sha256=?"
		applied, err = assignmentCAS(r.session, ctx, query, previous.revision+1, op, receipt.CheckedNS, raw, digest,
			o.ProviderProject, int64(o.IID), previous.revision, previous.operation, previous.digest)
	}
	if err == nil && applied {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	after, readErr := r.readReceipt(proof, o)
	if readErr == nil && after.receipt == receipt {
		return nil
	}
	if err != nil || readErr != nil {
		return errors.Join(errNativeMRUnavailable, err, readErr)
	}
	return errNativeMRChanged
}

func (r *NativeMRObservationsRepo) revalidateBinding(ctx context.Context, before nativeMRRead, polling bool) error {
	after, err := r.readBinding(ctx, before.binding.Origin.Run, polling)
	if err != nil {
		return err
	}
	if after.binding != before.binding {
		return nativeMRProofFailure("binding_recheck", nil)
	}
	if err := r.native.revalidateBusinessNativeAttempt(ctx, before.attempt); err != nil {
		return nativeMRProofFailure("attempt_recheck", err)
	}
	return nil
}

// ReadNativeMRObservation proves one exact native direct-mainline receipt. An
// absent or stale receipt is unavailable. It supplies no project-wide MR
// coverage and does not authorize a complete aggregate report.
func (r *NativeMRObservationsRepo) ReadNativeMRObservation(ctx context.Context, selection string,
	actor projectstore.BusinessReportActor, input NativeMRRun,
) (domain.MRDeliveryState, error) {
	var zero domain.MRDeliveryState
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scope, err := r.native.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == input.ProjectID }) {
		return zero, errBusinessReportDenied
	}
	receipt, err := r.readNativeMRReceipt(ctx, input)
	if err != nil {
		return zero, err
	}
	if err := r.revalidateNativeMRReceipt(ctx, receipt); err != nil {
		return zero, err
	}
	if err := r.native.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	return receipt.deliveryState(), nil
}

type nativeMRReceiptRead struct {
	read nativeMRRead
	row  nativeMRObservationRow
}

func (r nativeMRReceiptRead) deliveryState() domain.MRDeliveryState {
	poll := NativeMRPoll{binding: r.read.binding, previous: r.row}
	return poll.Claim().Row
}

func (r *NativeMRObservationsRepo) readNativeMRReceipt(ctx context.Context, input NativeMRRun) (nativeMRReceiptRead, error) {
	var zero nativeMRReceiptRead
	before, err := r.readBinding(ctx, input, false)
	if err != nil {
		return zero, err
	}
	row, err := r.readReceipt(ctx, before.binding.Origin)
	if err != nil {
		return zero, nativeMRProofFailure("receipt_read", err)
	}
	if row.revision == 0 {
		return zero, nativeMRProofFailure("receipt_missing", nil)
	}
	if row.receipt.Binding != before.binding {
		return zero, nativeMRProofFailure("receipt_stale", nil)
	}
	return nativeMRReceiptRead{read: before, row: row}, nil
}

func (r *NativeMRObservationsRepo) revalidateNativeMRReceipt(ctx context.Context, before nativeMRReceiptRead) error {
	if err := r.revalidateBinding(ctx, before.read, false); err != nil {
		return err
	}
	after, err := r.readReceipt(ctx, before.read.binding.Origin)
	if err != nil || after != before.row {
		return nativeMRProofFailure("receipt_recheck", err)
	}
	return nil
}
