// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

const maxReapBatch = 64

var _ storage.TaskClaims = (*TenantStore)(nil)

type projectTask struct {
	row       storage.RuntimeTask
	position  int64
	ordinal   int
	preferred bool
}

func leaseKey(project, id string) string { return "lease/" + project + "/" + id }

func leaseLost() error {
	return runtimeFault("LEASE_LOST", "This Agent no longer holds a valid lease.")
}

func worker(ctx context.Context, snap Snapshot, project, bearer string) (storage.RuntimeActor, time.Time, error) {
	actor, expiry, err := runtimeActor(ctx, snap, project, bearer)
	if err == nil && (actor.Owner || actor.Reviewer || (actor.Scope != "write" && actor.Scope != "admin")) {
		err = runtimeFault("FORBIDDEN", "Worker permission is required for this project.")
	}
	return actor, expiry, err
}

func normalizeClaim(cmd *storage.TaskClaimCommand) error {
	if !validProject(cmd.ProjectKey) || len(cmd.Labels) > storage.MaxTaskLabels {
		return runtimeFault("VALIDATION", "Invalid project or label filter.")
	}
	for _, key := range []string{cmd.TaskID, cmd.Change, cmd.RequestID} {
		if key != "" && !storage.ValidRuntimeIdentifier(key) {
			return runtimeFault("VALIDATION", "Invalid task, change or request identifier.")
		}
	}
	for _, label := range cmd.Labels {
		if !storage.ValidRuntimeIdentifier(label) {
			return runtimeFault("VALIDATION", "Invalid task label filter.")
		}
	}
	cmd.Labels = append([]string{}, cmd.Labels...)
	slices.Sort(cmd.Labels)
	cmd.Labels = slices.Compact(cmd.Labels)
	return nil
}

// Claim issues one new lease or replays the original currently usable lease.
func (s *TenantStore) Claim(ctx context.Context, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	if err := normalizeClaim(&cmd); err != nil {
		return nil, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, cmd.Project, cmd.TaskID, storage.CredentialTaskClaim)
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	fingerprint := contentRef(raw)
	kind := "claim-next"
	if cmd.TaskID != "" {
		kind = "claim-task"
	}
	return s.claimWithFingerprint(ctx, cmd, kind, fingerprint)
}

func (s *TenantStore) claimWithFingerprint(ctx context.Context, cmd storage.TaskClaimCommand, kind, fingerprint string) (*storage.TaskLease, error) {
	out, err := runRuntimeMutation(ctx, s, cmd.Tenant, func(tx *runtimeMutation) (*storage.TaskLease, error) {
		actor, expiry, err := worker(ctx, tx.snapshot, cmd.Project, cmd.Credential)
		if err != nil {
			return nil, err
		}
		project, err := projectRecord(ctx, tx.snapshot, cmd.Project)
		if err != nil {
			return nil, err
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return nil, err
		}
		if !expiry.After(at.Add(leaseClockMargin)) {
			return nil, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
		}
		key := storage.CommandKey{Project: cmd.Project, Principal: actor.ID, Kind: kind, RequestID: cmd.RequestID}
		if cmd.RequestID != "" {
			if lease, found, err := readClaimReceipt(ctx, tx.snapshot, cmd, key, fingerprint, at); found || err != nil {
				return lease, err
			}
		}
		lease, err := selectRuntimeClaim(ctx, tx, &project, cmd, actor.ID, at)
		if err != nil {
			return nil, err
		}
		if cmd.RequestID != "" {
			if err := writeClaimReceipt(tx, cmd, key, fingerprint, lease); err != nil {
				return nil, err
			}
		}
		if len(tx.changes) != 0 {
			before := expiry
			if lease != nil && lease.LeaseUntil.Before(before) {
				before = lease.LeaseUntil
			}
			tx.deadline = before.Add(-leaseClockMargin)
			tx.fenceLeaseTime(at, before)
			return lease, tx.put("project/"+project.ID, project)
		}
		return lease, nil
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return out, err
	}
	return s.reconcileClaim(ctx, cmd, kind, fingerprint)
}

func selectRuntimeClaim(ctx context.Context, tx *runtimeMutation, project *runtimeProject, cmd storage.TaskClaimCommand, agent string, at time.Time) (*storage.TaskLease, error) {
	row, err := selectRuntimeClaimTask(ctx, tx, project, cmd, agent, at)
	if err != nil || row == nil {
		return nil, err
	}
	return issueRuntimeLease(tx, project, *row, agent, at)
}

func selectRuntimeClaimTask(ctx context.Context, tx *runtimeMutation, project *runtimeProject, cmd storage.TaskClaimCommand, agent string, at time.Time) (*storage.RuntimeTask, error) {
	var candidates []projectTask
	if cmd.TaskID != "" {
		row, err := loadTaskRecord(ctx, tx.snapshot, cmd.Project, cmd.TaskID)
		if err != nil {
			return nil, err
		}
		candidates = []projectTask{{row: row}}
	} else {
		var err error
		candidates, err = projectTasks(ctx, tx.snapshot, *project)
		if err != nil {
			return nil, err
		}
	}
	if _, err := expireRuntimeLeases(tx, project, candidates, at, maxReapBatch, nil); err != nil {
		return nil, err
	}
	eligible := candidates[:0]
	for _, item := range candidates {
		row := item.row
		if row.Status != "todo" || row.RunnerRequest != "" || row.RunnerRetry || row.HumanOnly || (cmd.Change != "" && row.Change != cmd.Change) ||
			slices.ContainsFunc(cmd.Labels, func(label string) bool { return !slices.Contains(row.Labels, label) }) {
			continue
		}
		preferred, err := preferredAgent(ctx, tx.snapshot, row, agent, at)
		if err != nil {
			return nil, err
		}
		if preferred != "" && preferred != agent {
			continue
		}
		item.preferred = preferred == agent
		eligible = append(eligible, item)
	}
	slices.SortFunc(eligible, func(a, b projectTask) int {
		if a.preferred != b.preferred {
			if a.preferred {
				return -1
			}
			return 1
		}
		if order := cmp.Compare(b.row.Priority, a.row.Priority); order != 0 {
			return order
		}
		if (a.row.Attempt > 0) != (b.row.Attempt > 0) {
			if a.row.Attempt > 0 {
				return -1
			}
			return 1
		}
		if order := cmp.Compare(a.position, b.position); order != 0 {
			return order
		}
		return cmp.Compare(a.ordinal, b.ordinal)
	})
	for _, item := range eligible {
		row := item.row
		ready, err := runtimeDependenciesReady(ctx, tx.snapshot, *project, row)
		if err != nil {
			return nil, err
		}
		if !ready {
			if cmd.TaskID != "" {
				return nil, runtimeFault("DEPS_UNMET", "Task prerequisites are not satisfied.")
			}
			continue
		}
		return &row, nil
	}
	if cmd.TaskID != "" {
		return nil, runtimeFault("NOT_CLAIMABLE", "The task is unavailable for this Agent.")
	}
	return nil, nil
}

func runtimeDependenciesReady(ctx context.Context, snap Snapshot, project runtimeProject, row storage.RuntimeTask) (bool, error) {
	for _, dep := range row.Dependencies {
		prior, err := loadTaskRecord(ctx, snap, project.ID, dep.ID)
		if err != nil {
			return false, err
		}
		if prior.Status != "done" && (project.UnblockOn != "review" || prior.Status != "review") {
			return false, nil
		}
	}
	return true, nil
}

func issueRuntimeLease(tx *runtimeMutation, project *runtimeProject, row storage.RuntimeTask, agent string, at time.Time) (*storage.TaskLease, error) {
	if row.Generation == math.MaxInt64 || row.Attempt == math.MaxInt64 || row.Version == math.MaxInt64 {
		return nil, errors.New("ScyllaDB task lease counters are exhausted")
	}
	token := "claim_" + rand.Text()
	end := at.Add(storage.DefaultTaskLease)
	row.Status, row.Holder, row.LeaseUntil = "doing", agent, &end
	row.Attempt++
	row.Generation++
	row.Version++
	if err := tx.putLeasedTask(row); err != nil {
		return nil, err
	}
	if err := tx.put(leaseKey(project.ID, row.ID), contentRef([]byte(token))); err != nil {
		return nil, err
	}
	tx.changes = append(tx.changes, Mutation{Key: preferenceKey(project.ID, row.ID), Delete: true})
	if err := tx.event(project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: agent, Kind: "task_claimed", Status: row.Status, At: at}); err != nil {
		return nil, err
	}
	return currentLease(row, token), nil
}

func currentLease(row storage.RuntimeTask, token string) *storage.TaskLease {
	return &storage.TaskLease{TaskID: row.ID, AgentID: row.Holder, Token: token, Version: row.Version,
		Attempt: row.Attempt, LeaseGeneration: row.Generation, LeaseUntil: *row.LeaseUntil, Checkpoint: row.Checkpoint}
}

func activeRuntimeLease(ctx context.Context, snap Snapshot, row storage.RuntimeTask, agent, token string, generation int64, at time.Time) error {
	if row.RunnerRequest != "" || row.Status != "doing" || row.Holder != agent || (generation != 0 && row.Generation != generation) ||
		row.LeaseUntil == nil || !row.LeaseUntil.After(at.Add(leaseClockMargin)) {
		return leaseLost()
	}
	digest, found, err := record[string](ctx, snap, leaseKey(row.Project, row.ID))
	if err != nil {
		return err
	}
	if !found || subtle.ConstantTimeCompare([]byte(digest), []byte(contentRef([]byte(token)))) != 1 {
		return leaseLost()
	}
	return nil
}

func claimReceiptKey(key storage.CommandKey) string {
	return "receipt/" + key.Kind + "/" + key.Project + "/" + key.Principal + "/" + key.RequestID
}

func writeClaimReceipt(tx *runtimeMutation, cmd storage.TaskClaimCommand, key storage.CommandKey, fingerprint string, lease *storage.TaskLease) error {
	raw, err := json.Marshal(lease)
	if err != nil {
		return err
	}
	defer clear(raw)
	cipher, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return err
	}
	return tx.put(claimReceiptKey(key), storage.Receipt{Fingerprint: fingerprint, CredentialFingerprint: contentRef([]byte(cmd.Credential)),
		Body: cipher.Seal(nil, nil, raw, storage.ClaimReceiptCoordinates(cmd.Tenant, key))})
}

func readClaimReceipt(ctx context.Context, snap Snapshot, cmd storage.TaskClaimCommand, key storage.CommandKey, fingerprint string, at time.Time) (*storage.TaskLease, bool, error) {
	prior, found, err := record[storage.Receipt](ctx, snap, claimReceiptKey(key))
	if err != nil || !found {
		return nil, found, err
	}
	if prior.Fingerprint != fingerprint {
		return nil, true, runtimeFault("CONFLICT", "Request ID was used for a different claim.")
	}
	if prior.CredentialFingerprint != contentRef([]byte(cmd.Credential)) {
		return nil, true, leaseLost()
	}
	cipher, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return nil, true, err
	}
	raw, err := cipher.Open(nil, nil, prior.Body, storage.ClaimReceiptCoordinates(cmd.Tenant, key))
	if err != nil {
		return nil, true, ErrNodeIntegrity
	}
	defer clear(raw)
	var lease *storage.TaskLease
	if err := json.Unmarshal(raw, &lease); err != nil {
		return nil, true, ErrNodeIntegrity
	}
	if lease == nil {
		return nil, true, nil
	}
	if lease.AgentID != key.Principal || lease.LeaseGeneration <= 0 || lease.Token == "" {
		return nil, true, ErrNodeIntegrity
	}
	row, err := loadTaskRecord(ctx, snap, cmd.Project, lease.TaskID)
	if err != nil {
		return nil, true, err
	}
	if err := activeRuntimeLease(ctx, snap, row, key.Principal, lease.Token, lease.LeaseGeneration, at); err != nil {
		return nil, true, err
	}
	return lease, true, nil
}

func (s *TenantStore) reconcileClaim(ctx context.Context, cmd storage.TaskClaimCommand, kind, fingerprint string) (_ *storage.TaskLease, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original claim with the same identifier to reconcile the result.")
	if cmd.RequestID == "" {
		return nil, unknown
	}
	snap, err := s.OpenSnapshot(ctx, cmd.Tenant)
	if err != nil {
		return nil, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, expiry, err := worker(ctx, snap, cmd.Project, cmd.Credential)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return nil, err
		}
		return nil, unknown
	}
	at, err := leaseTime(ctx, snap)
	if err != nil || !expiry.After(at.Add(leaseClockMargin)) {
		return nil, unknown
	}
	key := storage.CommandKey{Project: cmd.Project, Principal: actor.ID, Kind: kind, RequestID: cmd.RequestID}
	lease, found, err := readClaimReceipt(ctx, snap, cmd, key, fingerprint, at)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return nil, err
		}
		return nil, unknown
	}
	if !found {
		return nil, unknown
	}
	return lease, nil
}
