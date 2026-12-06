// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

var _ storage.RuntimeKnowledgeMaintenance = (*TenantStore)(nil)

type knowledgeRetentionWork struct {
	Operation, RequestID, Fingerprint string
	Before                            time.Time
	Limit, FileVersions               int
	// Keep the new journal separate so older binaries cannot apply it without checking identity.
	Objects []graphblob.RetentionTarget `json:",omitempty"`
	Graphs  []legacyReservedGraphObject `json:",omitempty"`
}

type knowledgeRetentionStart struct {
	work   knowledgeRetentionWork
	result storage.RuntimeKnowledgeRetentionResult
}

// Older batches recorded locators but could not identify a replacement file.
type legacyReservedGraphObject struct {
	Directory, Name, Digest string
	Size                    int64
	Modified                time.Time
}

func knowledgeRetentionKey(project string) string {
	return "knowledge-retention/" + project
}

func knowledgeRetentionCommand(project, request string) storage.CommandKey {
	return storage.CommandKey{Project: project, Principal: "@owner", Kind: "knowledge-retention", RequestID: request}
}

func (s *TenantStore) RetainRuntimeKnowledge(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention,
) (_ storage.RuntimeKnowledgeRetentionResult, resultErr error) {
	var empty storage.RuntimeKnowledgeRetentionResult
	if err := validateFileRetention(key, in.MemoryFileRetentionInput); err != nil {
		return empty, err
	}
	if in.BlobMinAgeHours < 1 || in.BlobMinAgeHours > 24*365*100 ||
		(in.RequestID != "" && !storage.ValidRuntimeIdentifier(in.RequestID)) {
		return empty, runtimeFault("VALIDATION", "Supply a valid graph object age and optional request ID.")
	}
	if err := s.requireKnowledgeKeys(); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if s.graphBlobs != nil {
		guard, err := s.lockGraphProject(ctx, key, in.Apply)
		if err != nil {
			if in.Apply && in.RequestID != "" {
				prior, readErr := s.replaySettledKnowledgeRetention(ctx, key, owner, in)
				if readErr != nil && !errors.Is(readErr, ErrCollectionActive) {
					return empty, readErr
				}
				if readErr == nil && prior != nil {
					return *prior, nil
				}
			}
			return empty, err
		}
		defer func() { resultErr = errors.Join(resultErr, guard.Close()) }()
	}
	if !in.Apply {
		return s.previewKnowledgeRetention(ctx, key, owner, in)
	}
	fingerprint, err := in.Fingerprint()
	if err != nil {
		return empty, err
	}
	start, err := s.startKnowledgeRetention(ctx, key, owner, in, fingerprint)
	start, err = s.reconcileKnowledgeRetention(ctx, key, owner, in, fingerprint, start, err, true)
	if err != nil || start.work.Operation == "" {
		return start.result, err
	}
	removed, err := s.sweepKnowledgeRetention(ctx, key, owner, start.work)
	if err != nil {
		return empty, err
	}
	result, err := s.finishKnowledgeRetention(ctx, key, owner, start.work, removed)
	settled, err := s.reconcileKnowledgeRetention(ctx, key, owner, in, fingerprint, knowledgeRetentionStart{result: result}, err, false)
	return settled.result, err
}

func (s *TenantStore) reconcileKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention, fingerprint string, result knowledgeRetentionStart, err error, allowPending bool,
) (knowledgeRetentionStart, error) {
	if !errors.Is(err, ErrCommitUnknown) || in.RequestID == "" {
		return result, err
	}
	var empty knowledgeRetentionStart
	if ctx.Err() == nil {
		saved, found, readErr := s.readKnowledgeRetentionOutcome(ctx, key, owner, in, fingerprint, allowPending)
		if readErr == nil && found {
			if saved.work.Operation == "" {
				return saved, nil
			}
			// The graph collection cannot start while this preparation still has
			// a write pin. Prove or fence only the exact uncertain publication.
			var unresolved unresolvedTenantPublication
			if errors.As(err, &unresolved) && unresolved.pin.ID != "" {
				if _, err := s.RecoverTenantPublication(ctx, unresolved.pin); err == nil {
					return saved, nil
				}
			}
		}
		var fault *storage.TaskClaimError
		if errors.As(readErr, &fault) && (fault.Code == "UNAUTHORIZED" || fault.Code == "FORBIDDEN" || fault.Code == "CONFLICT") {
			return empty, readErr
		}
	}
	return empty, runtimeFault("COMMIT_UNKNOWN", "Replay the original knowledge retention request with the same identifier and parameters.")
}

// replaySettledKnowledgeRetention reads a pinned snapshot without modifying
// the batch. An active collection can still prevent a new snapshot pin.
func (s *TenantStore) replaySettledKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention,
) (*storage.RuntimeKnowledgeRetentionResult, error) {
	fingerprint, err := in.Fingerprint()
	if err != nil {
		return nil, err
	}
	saved, found, err := s.readKnowledgeRetentionOutcome(ctx, key, owner, in, fingerprint, false)
	if err != nil || !found {
		return nil, err
	}
	return &saved.result, nil
}

func (s *TenantStore) readKnowledgeRetentionOutcome(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention, fingerprint string, allowPending bool,
) (_ knowledgeRetentionStart, _ bool, resultErr error) {
	var saved knowledgeRetentionStart
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return saved, false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, owner); err != nil {
		return saved, false, err
	}
	command := knowledgeRetentionCommand(key.Project, in.RequestID)
	prior, found, err := record[storage.Receipt](ctx, view, claimReceiptKey(command))
	if err != nil {
		return saved, false, err
	}
	if found {
		saved.result, err = decodeKnowledgeRetentionReceipt(prior, fingerprint, in.Limit)
		return saved, true, err
	}
	if !allowPending {
		return saved, false, nil
	}
	saved.work, found, err = readKnowledgeRetentionWork(ctx, view, key, in.RequestID, fingerprint)
	return saved, found, err
}

func (s *TenantStore) previewKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention,
) (_ storage.RuntimeKnowledgeRetentionResult, resultErr error) {
	var empty storage.RuntimeKnowledgeRetentionResult
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	project, err := ownerProject(ctx, view, key, owner)
	if err != nil {
		return empty, err
	}
	at, err := leaseTime(ctx, view)
	if err != nil {
		return empty, err
	}
	_, files, err := planMemoryFileRetention(ctx, view, key, in.MemoryFileRetentionInput, at)
	if err != nil {
		return empty, err
	}
	graphs, err := s.planKnowledgeGraphRetention(ctx, view, key, project, knowledgeGraphCutoff(at, in), in.Limit)
	if err != nil {
		return empty, err
	}
	return storage.RuntimeKnowledgeRetentionResult{FileVersions: len(files), GraphObjects: len(graphs)}, nil
}

func knowledgeGraphCutoff(at time.Time, in storage.RuntimeKnowledgeRetention) time.Time {
	return at.Add(-time.Duration(in.BlobMinAgeHours) * time.Hour).UTC().Truncate(time.Millisecond)
}

func (s *TenantStore) planKnowledgeGraphRetention(ctx context.Context, view Snapshot, key storage.ProjectKey,
	project runtimeProject, cutoff time.Time, limit int,
) ([]graphPruneCandidate, error) {
	if len(project.Repositories) == 0 {
		return nil, nil
	}
	if err := s.requireGraphObjects(); err != nil {
		return nil, err
	}
	if _, ok := s.graphBlobs.(graphblob.JournalStore); !ok {
		return nil, runtimeFault("VALIDATION", "The graph blob store does not support resumable retention.")
	}
	state, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	refs, _, err := projectGraphReferences(ctx, view, key, project, pinnedGraphRoots(state))
	if err != nil {
		return nil, err
	}
	return s.graphPruneCandidates(ctx, refs, cutoff, limit)
}

func (s *TenantStore) startKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	in storage.RuntimeKnowledgeRetention, fingerprint string,
) (knowledgeRetentionStart, error) {
	var empty knowledgeRetentionStart
	state, err := s.tenantProtection(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	if fence := state.Collection; fence != nil && fence.Knowledge && fence.GraphProject == key.Project {
		view, err := s.Read(ctx, key.Tenant)
		if err != nil {
			return empty, err
		}
		// A killed process may leave its collection generation in force.
		view.readScope = &snapshotReadScope{}
		if _, err := ownerProject(ctx, view, key, owner); err != nil {
			return empty, err
		}
		work, present, err := readKnowledgeRetentionWork(ctx, view, key, in.RequestID, fingerprint)
		if err != nil {
			return empty, err
		}
		if !present || work.Operation != fence.ID || work.Limit != fence.GraphLimit || !work.Before.Equal(fence.Before) {
			return empty, ErrNodeIntegrity
		}
		return knowledgeRetentionStart{work: work}, nil
	}
	operation := "knowledge_" + strings.ToLower(rand.Text())
	return runRuntimeMutation(ctx, s, key.Tenant, func(tx *runtimeMutation) (knowledgeRetentionStart, error) {
		held, err := s.authorizeFileMaintenance(ctx, tx, key, owner)
		if err != nil {
			return empty, err
		}
		receipts := knowledgeReceipts{tx}
		if in.RequestID != "" {
			prior, found, err := receipts.Find(ctx, knowledgeRetentionCommand(key.Project, in.RequestID))
			if err != nil {
				return empty, err
			}
			if found {
				result, err := decodeKnowledgeRetentionReceipt(prior, fingerprint, in.Limit)
				return knowledgeRetentionStart{result: result}, err
			}
		}
		work, present, err := readKnowledgeRetentionWork(ctx, tx.snapshot, key, in.RequestID, fingerprint)
		if err != nil || present {
			return knowledgeRetentionStart{work: work}, err
		}
		files, expired, err := planMemoryFileRetention(ctx, tx.snapshot, key, in.MemoryFileRetentionInput, held.at)
		if err != nil {
			return empty, err
		}
		before := knowledgeGraphCutoff(held.at, in)
		graphs, err := s.planKnowledgeGraphRetention(ctx, tx.snapshot, key, held.project, before, in.Limit)
		if err != nil {
			return empty, err
		}
		targets, err := reserveGraphObjects(graphs)
		if err != nil {
			return empty, err
		}
		if err := tx.pruneMemoryFiles(files.heads, expired); err != nil {
			return empty, err
		}
		if len(targets) == 0 {
			result := storage.RuntimeKnowledgeRetentionResult{FileVersions: len(expired)}
			err := tx.completeKnowledgeRetention(ctx, &held, in.RequestID, fingerprint, result)
			return knowledgeRetentionStart{result: result}, err
		}
		work = knowledgeRetentionWork{Operation: operation, RequestID: in.RequestID, Fingerprint: fingerprint,
			Before: before, Limit: in.Limit, FileVersions: len(expired), Objects: targets}
		if err := tx.put(knowledgeRetentionKey(key.Project), work); err != nil {
			return empty, err
		}
		return knowledgeRetentionStart{work: work}, tx.publishKnowledgeEvent(&held, "knowledge_retention_prepared")
	})
}

func readKnowledgeRetentionWork(ctx context.Context, view Snapshot, key storage.ProjectKey, request, fingerprint string,
) (knowledgeRetentionWork, bool, error) {
	work, present, err := record[knowledgeRetentionWork](ctx, view, knowledgeRetentionKey(key.Project))
	if err != nil || !present {
		return work, present, err
	}
	if !work.valid() {
		return work, false, ErrNodeIntegrity
	}
	if work.Fingerprint != fingerprint || work.RequestID != request {
		return work, false, runtimeFault("CONFLICT", "A knowledge retention batch is in progress. Retry the original request.")
	}
	return work, true, nil
}

func (work knowledgeRetentionWork) valid() bool {
	count := len(work.Objects) + len(work.Graphs)
	if !storage.ValidRuntimeIdentifier(work.Operation) || (work.RequestID != "" && !storage.ValidRuntimeIdentifier(work.RequestID)) ||
		!validNodeRef(work.Fingerprint) || work.Before.IsZero() || work.Limit < 1 || work.Limit > graphCollectionLimit(true) ||
		work.FileVersions < 0 || work.FileVersions > work.Limit || count < 1 || count > work.Limit ||
		(len(work.Objects) != 0 && len(work.Graphs) != 0) {
		return false
	}
	seen := map[[2]string]bool{}
	for _, target := range work.retentionTargets() {
		locator := [2]string{target.Repository, target.Name}
		if !validGraphRetentionTarget(target) || !target.Modified.Before(work.Before) || seen[locator] ||
			(len(work.Objects) != 0 && target.Identity == "") {
			return false
		}
		seen[locator] = true
	}
	return true
}

// A legacy target with no identity can be confirmed absent, but cannot match a present object.
func (work knowledgeRetentionWork) retentionTargets() []graphblob.RetentionTarget {
	if len(work.Objects) != 0 {
		return work.Objects
	}
	targets := make([]graphblob.RetentionTarget, 0, len(work.Graphs))
	for _, item := range work.Graphs {
		targets = append(targets, graphblob.RetentionTarget{Repository: item.Directory, Name: item.Name,
			Digest: item.Digest, Size: item.Size, Modified: item.Modified})
	}
	return targets
}

func reserveGraphObjects(candidates []graphPruneCandidate) ([]graphblob.RetentionTarget, error) {
	out := make([]graphblob.RetentionTarget, 0, len(candidates))
	for _, entry := range candidates {
		target, err := graphblob.ReserveRetentionTarget(entry.directory, entry.file)
		if err != nil {
			return nil, runtimeFault("VALIDATION", "The graph blob store cannot identify versions for resumable retention.")
		}
		if !validGraphRetentionTarget(target) {
			return nil, ErrNodeIntegrity
		}
		out = append(out, target)
	}
	return out, nil
}

func validGraphRetentionTarget(target graphblob.RetentionTarget) bool {
	directory, ok := strings.CutPrefix(target.Repository, "repo_")
	if !ok || !validNodeRef(directory) || target.Size < 0 || target.Modified.IsZero() {
		return false
	}
	if target.Digest != "" {
		return validNodeRef(target.Digest) && target.Name == target.Digest+".json"
	}
	stage, ok := strings.CutPrefix(target.Name, ".stage-")
	return ok && len(stage) <= 64 && storage.ValidRuntimeIdentifier(stage)
}

func decodeKnowledgeRetentionReceipt(receipt storage.Receipt, fingerprint string, limit int) (storage.RuntimeKnowledgeRetentionResult, error) {
	var empty storage.RuntimeKnowledgeRetentionResult
	if receipt.Fingerprint != fingerprint {
		return empty, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	result, err := decodeArchiveValue[storage.RuntimeKnowledgeRetentionResult](receipt.Body)
	if err != nil || result.FileVersions < 0 || result.FileVersions > limit || result.GraphObjects < 0 || result.GraphObjects > limit {
		return empty, ErrNodeIntegrity
	}
	return result, nil
}

func (s *TenantStore) finishKnowledgeRetention(ctx context.Context, key storage.ProjectKey, owner string,
	work knowledgeRetentionWork, removed int,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	return runRuntimeMutation(ctx, s, key.Tenant, func(tx *runtimeMutation) (storage.RuntimeKnowledgeRetentionResult, error) {
		var empty storage.RuntimeKnowledgeRetentionResult
		held, err := s.authorizeFileMaintenance(ctx, tx, key, owner)
		if err != nil {
			return empty, err
		}
		pending, present, err := readKnowledgeRetentionWork(ctx, tx.snapshot, key, work.RequestID, work.Fingerprint)
		if err != nil {
			return empty, err
		}
		if !present || pending.Operation != work.Operation {
			return empty, ErrNodeIntegrity
		}
		tx.changes = append(tx.changes, Mutation{Key: knowledgeRetentionKey(key.Project), Delete: true})
		result := storage.RuntimeKnowledgeRetentionResult{FileVersions: pending.FileVersions, GraphObjects: removed}
		return result, tx.completeKnowledgeRetention(ctx, &held, work.RequestID, work.Fingerprint, result)
	})
}

func (tx *runtimeMutation) completeKnowledgeRetention(ctx context.Context, held *heldTask, request, fingerprint string,
	result storage.RuntimeKnowledgeRetentionResult,
) error {
	if request != "" {
		body, err := json.Marshal(result)
		if err != nil {
			return err
		}
		receipts := knowledgeReceipts{tx}
		if err := receipts.Save(ctx, knowledgeRetentionCommand(held.project.ID, request), storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
			return err
		}
	}
	if result.FileVersions != 0 || result.GraphObjects != 0 {
		return tx.publishKnowledgeEvent(held, "knowledge_retention_applied")
	}
	return nil
}
