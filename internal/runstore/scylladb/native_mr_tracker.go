// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/tracker"

	"github.com/gocql/gocql"
)

var errNativeMRTrackerUnavailable = apperr.New(apperr.Unavailable, "MR 缺少可核验的提供方归属").
	With("code", "native_mr_tracker_evidence_unavailable")

type NativeMRTrackerRepo struct {
	keyspace string
	ledger   *NativeMRObservationsRepo
	hosts    *GitHTTPSRepo
}

func NewNativeMRTrackerRepo(keyspace string, ledger *NativeMRObservationsRepo, hosts *GitHTTPSRepo) (*NativeMRTrackerRepo, error) {
	if !ledger.TrackerWitnessAvailable() || hosts == nil || hosts.accounts == nil || hosts.session != ledger.session ||
		!ledger.native.issues.NativeMRDiscoveryAvailable() ||
		ledger.trackerTable != qualifiedTable(keyspace, nativeMRTrackerTable) ||
		hosts.accounts.table != ledger.native.issues.accounts.table || hosts.hosts != qualifiedTable(keyspace, gitHTTPSHostTable) ||
		hosts.credentials != qualifiedTable(keyspace, gitHTTPSCredentialTable) {
		return nil, errNativeMRTrackerUnavailable
	}
	return &NativeMRTrackerRepo{keyspace: keyspace, ledger: ledger, hosts: hosts}, nil
}

type nativeMRTrackerReceipt struct {
	NativeRevision       int64
	NativeOperation      gocql.UUID
	NativeDigest         string
	ProviderRepositoryID int64
	AuthorizationDigest  string
}

type nativeMRTrackerRow struct {
	receipt nativeMRTrackerReceipt
	digest  string
}

func (p nativeMRTrackerReceipt) valid() bool {
	return p.NativeRevision > 0 && p.NativeOperation != (gocql.UUID{}) && p.ProviderRepositoryID > 0 &&
		p.NativeDigest != "" && canonicalSHA256(p.NativeDigest) == p.NativeDigest &&
		p.AuthorizationDigest != "" && canonicalSHA256(p.AuthorizationDigest) == p.AuthorizationDigest
}

func (p nativeMRTrackerReceipt) matches(row nativeMRObservationRow) bool {
	return p.NativeRevision == row.revision && p.NativeOperation == row.operation && p.NativeDigest == row.digest
}

func (r *NativeMRTrackerRepo) readWitness(ctx context.Context, origin nativeMROrigin) (nativeMRTrackerRow, error) {
	var row nativeMRTrackerRow
	var raw []byte
	query := "SELECT receipt,receipt_sha256 FROM " + r.ledger.trackerTable + " WHERE provider_project=? AND review_iid=?"
	err := assignmentRead(r.ledger.session, ctx, query, origin.ProviderProject, int64(origin.IID)).Scan(&raw, &row.digest)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil || len(raw) > 1024 || artifactDigest(raw) != row.digest || json.Unmarshal(raw, &row.receipt) != nil || !row.receipt.valid() {
		return nativeMRTrackerRow{}, errors.Join(errNativeMRTrackerUnavailable, err)
	}
	canonical, err := json.Marshal(row.receipt)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nativeMRTrackerRow{}, errNativeMRTrackerUnavailable
	}
	return row, nil
}

func nativeMRTrackerHost(project string) (platform, host string, ok bool) {
	if nativeMRProviderRemote(project) == "" {
		return "", "", false
	}
	if platform, host, _, ok = domain.ExternalMRProject(project); ok {
		return platform, host, true
	}
	if strings.HasPrefix(project, "github:") {
		return domain.GitPlatformGitHub, "github.com", true
	}
	return "", "", false
}

func (r *NativeMRTrackerRepo) currentAuthorization(ctx context.Context, binding nativeMRBinding, digest string) error {
	platform, host, ok := nativeMRTrackerHost(binding.Origin.ProviderProject)
	if !ok {
		return errNativeMRTrackerUnavailable
	}
	key, err := r.hosts.MRHostAuthorizationKey(ctx, binding.RegisteredBy, host, platform)
	if err != nil || key == "" || artifactDigest([]byte(key)) != digest {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	return nil
}

func (r *NativeMRTrackerRepo) currentPoll(ctx context.Context, poll NativeMRPoll) bool {
	if poll.previous.revision == 0 {
		return false
	}
	witness, err := r.readWitness(ctx, poll.binding.Origin)
	return err == nil && witness.receipt.matches(poll.previous) && r.currentAuthorization(ctx, poll.binding, witness.receipt.AuthorizationDigest) == nil
}

// NextPolls rediscovers old terminal observations without provider authority.
func (r *NativeMRTrackerRepo) NextPolls(ctx context.Context, cursor *NativeMRDiscoveryCursor, staleBefore time.Time) ([]NativeMRPoll, error) {
	return r.ledger.nextNativeMRPolls(ctx, cursor, staleBefore, r.currentPoll)
}

// Record binds the exact Tracker claim to the normal MR observation and its
// host authorization. A partially completed write is retried by discovery.
func (r *NativeMRTrackerRepo) Record(ctx context.Context, poll NativeMRPoll, observation tracker.DirectMRObservation) error {
	ctx, stop := context.WithTimeout(ctx, projectTimeout)
	defer stop()
	provider, ok := observation.ForClaim(poll.Claim())
	platform, host, canonical := nativeMRTrackerHost(poll.binding.Origin.ProviderProject)
	if !ok || !canonical || provider.Host != host || provider.Platform != platform || provider.AuthorizationKey == "" {
		return errNativeMRTrackerUnavailable
	}
	digest := artifactDigest([]byte(provider.AuthorizationKey))
	if err := r.currentAuthorization(ctx, poll.binding, digest); err != nil {
		return err
	}
	origin := poll.binding.Origin
	if err := r.ledger.native.issues.nativeMRCandidates.require(ctx, origin.Run); err != nil {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	before, err := r.readWitness(ctx, origin)
	if err != nil || before.digest != "" && before.receipt.ProviderRepositoryID != provider.RepositoryID {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	if err := r.ledger.RecordNativeMRObservation(ctx, poll, provider.Remote, provider.Source, provider.Value); err != nil {
		return err
	}
	native, err := r.ledger.readNativeMRReceipt(ctx, origin.Run)
	if err != nil || native.read.binding != poll.binding || native.row.receipt.State != provider.Value.State ||
		!native.deliveryState().CheckedAt.Equal(provider.Value.CheckedAt) || !native.deliveryState().MergedAt.Equal(provider.Value.MergedAt) {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	if err := r.currentAuthorization(ctx, poll.binding, digest); err != nil {
		return err
	}
	want := nativeMRTrackerReceipt{NativeRevision: native.row.revision, NativeOperation: native.row.operation,
		NativeDigest: native.row.digest, ProviderRepositoryID: provider.RepositoryID, AuthorizationDigest: digest}
	if err := r.writeWitness(ctx, origin, before, want); err != nil {
		return err
	}
	return r.revalidate(ctx, native, want)
}

func (r *NativeMRTrackerRepo) writeWitness(ctx context.Context, origin nativeMROrigin, before nativeMRTrackerRow, want nativeMRTrackerReceipt) error {
	if !want.valid() || before.receipt.NativeRevision > want.NativeRevision ||
		before.receipt.NativeRevision == want.NativeRevision && before.receipt != want {
		return errNativeMRTrackerUnavailable
	}
	if before.receipt == want {
		return nil
	}
	raw, err := json.Marshal(want)
	if err != nil {
		return errNativeMRTrackerUnavailable
	}
	digest := artifactDigest(raw)
	var applied bool
	if before.digest == "" {
		query := "INSERT INTO " + r.ledger.trackerTable + " (provider_project,review_iid,receipt,receipt_sha256) VALUES (?,?,?,?) IF NOT EXISTS"
		applied, err = assignmentCAS(r.ledger.session, ctx, query, origin.ProviderProject, int64(origin.IID), raw, digest)
	} else {
		query := "UPDATE " + r.ledger.trackerTable + " SET receipt=?,receipt_sha256=? WHERE provider_project=? AND review_iid=? IF receipt_sha256=?"
		applied, err = assignmentCAS(r.ledger.session, ctx, query, raw, digest, origin.ProviderProject, int64(origin.IID), before.digest)
	}
	if err == nil && applied {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	current, readErr := r.readWitness(proof, origin)
	if readErr == nil && current.receipt == want {
		return nil
	}
	return errors.Join(errNativeMRTrackerUnavailable, err, readErr)
}

func (r *NativeMRTrackerRepo) revalidate(ctx context.Context, native nativeMRReceiptRead, witness nativeMRTrackerReceipt) error {
	if err := r.ledger.native.issues.nativeMRCandidates.require(ctx, native.read.binding.Origin.Run); err != nil {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	if err := r.ledger.revalidateNativeMRReceipt(ctx, native); err != nil {
		return err
	}
	return r.revalidateWitness(ctx, native, witness)
}

func (r *NativeMRTrackerRepo) captureWitness(ctx context.Context, native nativeMRReceiptRead) (nativeMRTrackerReceipt, error) {
	witness, err := r.readWitness(ctx, native.read.binding.Origin)
	if err != nil || !witness.receipt.matches(native.row) {
		return nativeMRTrackerReceipt{}, errors.Join(errNativeMRTrackerUnavailable, err)
	}
	if err := r.currentAuthorization(ctx, native.read.binding, witness.receipt.AuthorizationDigest); err != nil {
		return nativeMRTrackerReceipt{}, err
	}
	return witness.receipt, nil
}

// The caller must also revalidate the native receipt and candidate used by the witness.
func (r *NativeMRTrackerRepo) revalidateWitness(ctx context.Context, native nativeMRReceiptRead, witness nativeMRTrackerReceipt) error {
	current, err := r.readWitness(ctx, native.read.binding.Origin)
	if err != nil || current.receipt != witness || !witness.matches(native.row) {
		return errors.Join(errNativeMRTrackerUnavailable, err)
	}
	return r.currentAuthorization(ctx, native.read.binding, witness.AuthorizationDigest)
}

// NativeMRTrackerEvidence is attributable to one original native checkout.
// A direct review receipt is not a census of the project's providers or MRs.
type NativeMRTrackerEvidence struct {
	ProjectID, RunID, RepositoryID string
	ProviderRepositoryID           int64
	State                          domain.MRDeliveryState
}

func (p nativeMRTrackerReceipt) evidence(native nativeMRReceiptRead) NativeMRTrackerEvidence {
	origin := native.read.binding.Origin
	return NativeMRTrackerEvidence{ProjectID: origin.Run.ProjectID, RunID: origin.Run.RunID, RepositoryID: origin.Repository,
		ProviderRepositoryID: p.ProviderRepositoryID, State: native.deliveryState()}
}

func (r *NativeMRTrackerRepo) ReadEvidence(ctx context.Context, selection string, actor projectstore.BusinessReportActor,
	run NativeMRRun,
) (NativeMRTrackerEvidence, error) {
	var zero NativeMRTrackerEvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	ctx, stop := context.WithTimeout(ctx, projectTimeout)
	defer stop()
	scopes := r.ledger.native.scopes
	scope, err := scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == run.ProjectID }) {
		return zero, errBusinessReportDenied
	}
	if err := RequireMySQLScyllaRuntimeAllowed(ctx, r.ledger.session, r.keyspace); err != nil {
		return zero, errors.Join(errNativeMRTrackerUnavailable, err)
	}
	if err := r.ledger.native.issues.nativeMRCandidates.require(ctx, run); err != nil {
		return zero, errors.Join(errNativeMRTrackerUnavailable, err)
	}
	native, err := r.ledger.readNativeMRReceipt(ctx, run)
	if err != nil {
		return zero, err
	}
	state := native.deliveryState()
	if !currentBusinessNativeMRState(state, time.Now().UTC()) {
		return zero, errNativeMRTrackerUnavailable
	}
	witness, err := r.captureWitness(ctx, native)
	if err != nil {
		return zero, err
	}
	if err := r.revalidate(ctx, native, witness); err != nil {
		return zero, err
	}
	if err := scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	if err := RequireMySQLScyllaRuntimeAllowed(ctx, r.ledger.session, r.keyspace); err != nil {
		return zero, errors.Join(errNativeMRTrackerUnavailable, err)
	}
	return witness.evidence(native), nil
}
