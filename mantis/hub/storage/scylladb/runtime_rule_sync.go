// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

const (
	ruleSyncStateFamily = "rule-sync"
	ruleSyncIndexFamily = "rule-sync-index"
	ruleSyncCommand     = "report_rule_sync"
)

var _ storage.RuntimeRuleWorkspaces = (*TenantStore)(nil)

func validRuleSyncScope(project string, scope storage.RuleSyncScope) bool {
	if scope.Project != project || !storage.ValidRuntimeIdentifier(project) ||
		(scope.RepositoryID != "" && !storage.ValidRuntimeIdentifier(scope.RepositoryID)) ||
		!validNodeRef(scope.WorkspaceID) || scope.Machine == "" || len(scope.Machine) > 128 ||
		!utf8.ValidString(scope.Machine) || strings.TrimSpace(scope.Machine) != scope.Machine ||
		strings.ContainsFunc(scope.Machine, unicode.IsControl) {
		return false
	}
	if scope.Target == "claude" {
		return scope.ClaudeMode == "inline" || scope.ClaudeMode == "import"
	}
	return (scope.Target == "codex" || scope.Target == "cursor") && scope.ClaudeMode == ""
}

func validRuleSyncReceipt(project string, receipt storage.RuleSyncReceipt) bool {
	return validRuleSyncScope(project, receipt.RuleSyncScope) && storage.ValidRuntimeIdentifier(receipt.Principal) &&
		receipt.Revision > 0 && storage.ValidRuntimeIdentifier(receipt.RequestID) &&
		validNodeRef(receipt.ManifestDigest) && !receipt.SyncedAt.IsZero()
}

func ruleSyncStateKey(principal string, scope storage.RuleSyncScope) string {
	// Claude's installation modes share one revision for the same workspace slot.
	coordinate := strings.Join([]string{scope.RepositoryID, principal, scope.Machine, scope.WorkspaceID, scope.Target}, "\x00")
	return ruleSyncStateFamily + "/" + scope.Project + "/" + contentRef([]byte(coordinate))
}

func ruleSyncReceiptKey(project, principal, request string) string {
	return "receipt/" + ruleSyncCommand + "/" + project + "/" + principal + "/" + request
}

func readRuleSyncState(ctx context.Context, snap Snapshot, principal string, scope storage.RuleSyncScope) (*storage.RuleSyncReceipt, error) {
	key := ruleSyncStateKey(principal, scope)
	row, found, err := record[storage.RuleSyncReceipt](ctx, snap, key)
	if err != nil || !found {
		return nil, err
	}
	if !validRuleSyncReceipt(scope.Project, row) || ruleSyncStateKey(row.Principal, row.RuleSyncScope) != key {
		return nil, ErrNodeIntegrity
	}
	return &row, nil
}

func ruleSyncDigest(ctx context.Context, snap Snapshot, key storage.ProjectKey, project runtimeProject, actor storage.RuntimeActor,
	scope storage.RuleSyncScope, render storage.RuntimeRuleManifest) (string, error) {
	selected, err := readRuntimeRuleRendering(ctx, snap, key, actor, project, scope.RepositoryID, "", scope.Target)
	if err != nil {
		return "", err
	}
	digest, err := render(ctx, scope, selected)
	if err == nil && digest != "" && !validNodeRef(digest) {
		return "", ErrNodeIntegrity
	}
	return digest, err
}

func ruleSyncWriter(actor storage.RuntimeActor) bool {
	return actor.Owner || actor.Scope == "write" || actor.Scope == "admin"
}

func (s *TenantStore) ReadRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, credential string, scope storage.RuleSyncScope,
	render storage.RuntimeRuleManifest) (_ storage.RuleSyncStatus, resultErr error) {
	var empty storage.RuleSyncStatus
	if !validProject(key) || !validRuleSyncScope(key.Project, scope) || render == nil {
		return empty, runtimeFault("VALIDATION", "Supply a valid workspace and rule target.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	snap.verifiedNodes = make(map[string]treeNode)
	actor, _, err := runtimeActor(ctx, snap, key.Project, credential)
	if err != nil {
		return empty, err
	}
	project, err := projectRecord(ctx, snap, key.Project)
	if err != nil {
		return empty, err
	}
	digest, err := ruleSyncDigest(ctx, snap, key, project, actor, scope, render)
	if err != nil {
		return empty, err
	}
	if digest == "" {
		return empty, ErrNodeIntegrity
	}
	receipt, err := readRuleSyncState(ctx, snap, actor.ID, scope)
	if err != nil {
		return empty, err
	}
	out := storage.RuleSyncStatus{RuleSyncScope: scope, CurrentDigest: digest, State: "unreported", Receipt: receipt, CanReport: ruleSyncWriter(actor)}
	if receipt != nil {
		out.State = "out_of_date"
		if receipt.ClaudeMode == scope.ClaudeMode && receipt.ManifestDigest == digest {
			out.State = "current"
		}
	}
	return out, nil
}

func (s *TenantStore) WriteRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, credential string, in storage.RuleSyncReport,
	render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	var empty storage.RuleSyncReceipt
	if !validProject(key) || !validRuleSyncScope(key.Project, in.RuleSyncScope) || in.ExpectedRevision == nil ||
		*in.ExpectedRevision < 0 || *in.ExpectedRevision == math.MaxInt64 ||
		!storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.ManifestDigest) || render == nil {
		return empty, runtimeFault("VALIDATION", "Supply a workspace, request ID, installed digest and expected receipt revision.")
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return empty, err
	}
	fingerprint := contentRef(raw)
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeMutation(ctx, s, key.Tenant, func(tx *runtimeMutation) (storage.RuleSyncReceipt, error) {
		actor, expires, err := authorizeRuleSyncWriter(ctx, tx.snapshot, key.Project, credential)
		if err != nil {
			return empty, err
		}
		project, err := projectRecord(ctx, tx.snapshot, key.Project)
		if err != nil {
			return empty, err
		}
		if replay, found, err := findRuleSyncReceipt(ctx, tx.snapshot, actor.ID, in, fingerprint); found || err != nil {
			return replay, err
		}
		tx.deadline = expires
		return tx.confirmRuleSync(ctx, key, project, actor, in, render, fingerprint)
	})
	if errors.Is(err, ErrCommitUnknown) {
		return s.reconcileRuleSyncReceipt(ctx, key, credential, in, fingerprint)
	}
	return out, err
}

func authorizeRuleSyncWriter(ctx context.Context, snap Snapshot, project, credential string) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := runtimeActor(ctx, snap, project, credential)
	if err == nil && !ruleSyncWriter(actor) {
		err = runtimeFault("FORBIDDEN", "A project writing credential is required to record a rules sync.")
	}
	return actor, expires, err
}

func findRuleSyncReceipt(ctx context.Context, snap Snapshot, principal string, in storage.RuleSyncReport, fingerprint string) (storage.RuleSyncReceipt, bool, error) {
	var empty storage.RuleSyncReceipt
	key := ruleSyncReceiptKey(in.Project, principal, in.RequestID)
	prior, found, err := record[storage.Receipt](ctx, snap, key)
	if err != nil || !found {
		return empty, found, err
	}
	row, err := decodeRuleSyncReceipt(key, prior)
	if err != nil {
		return empty, true, err
	}
	if prior.Fingerprint != fingerprint {
		return empty, true, runtimeFault("CONFLICT", "Request ID was already used with different rule sync parameters.")
	}
	return row, true, nil
}

func decodeRuleSyncReceipt(key string, prior storage.Receipt) (storage.RuleSyncReceipt, error) {
	row, err := decodeArchiveValue[storage.RuleSyncReceipt](prior.Body)
	if err != nil || !validRuleSyncReceipt(row.Project, row) || ruleSyncReceiptKey(row.Project, row.Principal, row.RequestID) != key ||
		prior.CredentialFingerprint != "" {
		return storage.RuleSyncReceipt{}, ErrNodeIntegrity
	}
	expected := row.Revision - 1
	raw, err := json.Marshal(storage.RuleSyncReport{RuleSyncScope: row.RuleSyncScope, ExpectedRevision: &expected,
		RequestID: row.RequestID, ManifestDigest: row.ManifestDigest})
	if err != nil || contentRef(raw) != prior.Fingerprint {
		return storage.RuleSyncReceipt{}, ErrNodeIntegrity
	}
	return row, nil
}

func (s *TenantStore) reconcileRuleSyncReceipt(ctx context.Context, key storage.ProjectKey, credential string,
	in storage.RuleSyncReport, fingerprint string) (_ storage.RuleSyncReceipt, resultErr error) {
	var empty storage.RuleSyncReceipt
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original rule sync request to reconcile the result.")
	snap, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, _, err := authorizeRuleSyncWriter(ctx, snap, key.Project, credential)
	if err != nil {
		return empty, unknown
	}
	if row, found, err := findRuleSyncReceipt(ctx, snap, actor.ID, in, fingerprint); found {
		return row, err
	}
	return empty, unknown
}

func (tx *runtimeMutation) confirmRuleSync(ctx context.Context, key storage.ProjectKey, project runtimeProject, actor storage.RuntimeActor,
	in storage.RuleSyncReport, render storage.RuntimeRuleManifest, fingerprint string) (storage.RuleSyncReceipt, error) {
	var empty storage.RuleSyncReceipt
	current, err := readRuleSyncState(ctx, tx.snapshot, actor.ID, in.RuleSyncScope)
	if err != nil {
		return empty, err
	}
	var revision int64
	if current != nil {
		revision = current.Revision
	}
	if revision != *in.ExpectedRevision {
		return empty, runtimeFault("VERSION_CONFLICT", "The workspace receipt changed. Refresh its status and retry.")
	}
	digest, err := ruleSyncDigest(ctx, tx.snapshot, key, project, actor, in.RuleSyncScope, render)
	if err != nil {
		return empty, err
	}
	if digest != in.ManifestDigest {
		return empty, runtimeFault("VERSION_CONFLICT", "Published rules changed before confirmation. Synchronize the current manifest.")
	}
	out := storage.RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: actor.ID, Revision: revision + 1,
		RequestID: in.RequestID, ManifestDigest: digest, SyncedAt: tx.snapshot.observedTime().UTC().Truncate(time.Microsecond)}
	if err := tx.put(ruleSyncStateKey(actor.ID, in.RuleSyncScope), out); err != nil {
		return empty, err
	}
	if err := tx.updateRuleSyncDirectories(ctx, out); err != nil {
		return empty, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return empty, err
	}
	prior := storage.Receipt{Fingerprint: fingerprint, Body: body}
	if err := tx.put(ruleSyncReceiptKey(key.Project, actor.ID, in.RequestID), prior); err != nil {
		return empty, err
	}
	if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: actor.ID, Kind: "rule.synced", Status: in.Target, At: out.SyncedAt}); err != nil {
		return empty, err
	}
	return out, tx.put("project/"+key.Project, project)
}
