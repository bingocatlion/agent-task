// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const ruleSyncCollection = "rule_sync_states"

type ruleSyncID struct {
	Scope      projectID `bson:",inline"`
	Repository string    `bson:"repository"`
	Principal  string    `bson:"principal"`
	Machine    string    `bson:"machine"`
	Workspace  string    `bson:"workspace"`
	Target     string    `bson:"target"`
}

type ruleSyncDocument struct {
	ID              ruleSyncID              `bson:"_id"`
	Value           storage.RuleSyncReceipt `bson:"value"`
	SyncedSubmillis int                     `bson:"synced_submillis,omitempty"`
}

const ruleSyncCommand = "report_rule_sync"

func makeRuleSyncID(p projectID, principal string, scope storage.RuleSyncScope) ruleSyncID {
	return ruleSyncID{Scope: p, Repository: scope.RepositoryID, Principal: principal, Machine: scope.Machine,
		Workspace: scope.WorkspaceID, Target: scope.Target}
}

func validRuleSyncScope(p projectID, in storage.RuleSyncScope) bool {
	if p.Project != in.Project || !validRuleScope(p.Tenant, storage.RuleSetScope{Project: p.Project, RepositoryID: in.RepositoryID}) ||
		p.Project == "" || !canonicalRuleDigest(in.WorkspaceID) || len(in.Machine) > 128 ||
		!utf8.ValidString(in.Machine) || strings.TrimSpace(in.Machine) != in.Machine || in.Machine == "" ||
		strings.ContainsFunc(in.Machine, unicode.IsControl) {
		return false
	}
	if in.Target == "claude" {
		return in.ClaudeMode == "inline" || in.ClaudeMode == "import"
	}
	return (in.Target == "codex" || in.Target == "cursor") && in.ClaudeMode == ""
}

// WriteRuntimeRuleSync confirms an installation against the current manifest.
func (s *Store) WriteRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleSyncReport,
	render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	var empty storage.RuleSyncReceipt
	p := keyForProject(key)
	if !validRuleSyncScope(p, in.RuleSyncScope) || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 ||
		*in.ExpectedRevision == math.MaxInt64 || !identifier.MatchString(in.RequestID) || !canonicalRuleDigest(in.ManifestDigest) || render == nil {
		return empty, fault("VALIDATION", "Supply a workspace, request ID, installed digest and expected receipt version.")
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return empty, err
	}
	fingerprint := digestCredential(string(raw))
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuleSyncReceipt, error) {
		actor, project, err := s.fenceRuleSyncReporter(ctx, key, token)
		if err != nil {
			return empty, err
		}
		id := makeRuleSyncID(p, actor.ID, in.RuleSyncScope)
		cmd := receiptID{Scope: p, Principal: actor.ID, Kind: ruleSyncCommand, Request: in.RequestID}
		prior, found, err := readTaskResultReceipt[storage.RuleSyncReceipt](ctx, s, cmd, fingerprint)
		if err != nil {
			return empty, err
		}
		if found {
			row := ruleSyncDocument{ID: id, Value: prior}
			if !row.valid() || prior.RuleSyncScope != in.RuleSyncScope || prior.RequestID != in.RequestID ||
				prior.Revision != *in.ExpectedRevision+1 || prior.ManifestDigest != in.ManifestDigest {
				return empty, errors.New("MongoDB returned a mismatched workspace command receipt")
			}
			return prior, nil
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		out, err := s.confirmRuleSyncReport(ctx, project, actor, id, in, render)
		if err != nil {
			return empty, err
		}
		return out, saveTaskResultReceipt(ctx, s, cmd, fingerprint, out)
	})
}

func (s *Store) fenceRuleSyncReporter(ctx context.Context, key storage.ProjectKey, token string) (storage.RuntimeActor, projectState, error) {
	actor, err := s.fenceActor(ctx, key.Tenant, key.Project, token)
	if err != nil {
		return actor, projectState{}, err
	}
	if !canReportRuleSync(actor) {
		return actor, projectState{}, fault("FORBIDDEN", "A project writing credential is required to record a rules sync.")
	}
	p, err := s.fenceLeaseProject(ctx, key)
	if err != nil {
		return actor, p, err
	}
	if p.ID != keyForProject(key) {
		return actor, p, errors.New("MongoDB returned an invalid fenced rules sync project")
	}
	if !actor.Owner {
		_, err = s.workerCredentialDeadline(ctx, p, token)
	}
	return actor, p, err
}

func canReportRuleSync(actor storage.RuntimeActor) bool {
	return actor.Owner || actor.Scope == "write" || actor.Scope == "admin"
}

func (s *Store) confirmRuleSyncReport(ctx context.Context, p projectState, actor storage.RuntimeActor, id ruleSyncID,
	in storage.RuleSyncReport, render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	var empty storage.RuleSyncReceipt
	prior, err := s.readRuleSyncReceipt(ctx, id)
	if err != nil {
		return empty, err
	}
	revision := int64(0)
	if prior != nil {
		revision = prior.Revision
	}
	if revision != *in.ExpectedRevision {
		return empty, fault("VERSION_CONFLICT", "The workspace receipt changed. Refresh its status and retry.")
	}
	digest, err := s.currentRuleSyncDigest(ctx, p, actor, in.RuleSyncScope, render, true)
	if err != nil {
		return empty, err
	}
	if digest != in.ManifestDigest {
		return empty, fault("VERSION_CONFLICT", "Published rules changed before confirmation. Synchronize the current manifest.")
	}
	out := storage.RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: actor.ID, Revision: revision + 1,
		RequestID: in.RequestID, ManifestDigest: digest, SyncedAt: p.LeaseClock.UTC()}
	row := ruleSyncDocument{ID: id, Value: out}
	_, err = s.db.Collection(ruleSyncCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: id}}, row, options.Replace().SetUpsert(true))
	if err != nil {
		return empty, err
	}
	return out, s.appendLeaseEvent(ctx, &p, "", actor.ID, "rule.synced", in.Target)
}

// ReadRuntimeRuleSync compares the caller's workspace receipt with the present rule view.
func (s *Store) ReadRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleSyncScope,
	render storage.RuntimeRuleManifest) (storage.RuleSyncStatus, error) {
	var empty storage.RuleSyncStatus
	if !validRuleSyncScope(keyForProject(key), in) || render == nil {
		return empty, fault("VALIDATION", "Supply a valid workspace and rule target.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleSyncStatus, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return empty, err
		}
		digest, err := s.currentRuleSyncDigest(ctx, p, actor, in, render, false)
		if err != nil {
			return empty, err
		}
		if digest == "" {
			return empty, errors.New("Rule manifest renderer returned an empty digest")
		}
		receipt, err := s.readRuleSyncReceipt(ctx, makeRuleSyncID(p.ID, actor.ID, in))
		state := "unreported"
		if receipt != nil {
			state = "out_of_date"
			if receipt.ClaudeMode == in.ClaudeMode && receipt.ManifestDigest == digest {
				state = "current"
			}
		}
		return storage.RuleSyncStatus{RuleSyncScope: in, CurrentDigest: digest, State: state, Receipt: receipt,
			CanReport: canReportRuleSync(actor)}, err
	})
}

func (s *Store) currentRuleSyncDigest(ctx context.Context, p projectState, actor storage.RuntimeActor, scope storage.RuleSyncScope,
	render storage.RuntimeRuleManifest, confirming bool) (string, error) {
	rules, err := s.readRuleRenderingSnapshot(ctx, p, actor, scope.RepositoryID, "", scope.Target, confirming)
	if err != nil {
		return "", err
	}
	digest, err := render(ctx, scope, rules)
	if err == nil && digest != "" && !canonicalRuleDigest(digest) {
		return "", errors.New("Rule manifest renderer returned an invalid digest")
	}
	return digest, err
}

func (row ruleSyncDocument) valid() bool {
	r := row.Value
	return row.ID == makeRuleSyncID(row.ID.Scope, r.Principal, r.RuleSyncScope) && validRuleSyncScope(row.ID.Scope, r.RuleSyncScope) &&
		identifier.MatchString(r.Principal) && identifier.MatchString(r.RequestID) && canonicalRuleDigest(r.ManifestDigest) &&
		r.Revision > 0 && !r.SyncedAt.IsZero() && validRuleSubmillis(row.SyncedSubmillis)
}

func (s *Store) readRuleSyncReceipt(ctx context.Context, id ruleSyncID) (*storage.RuleSyncReceipt, error) {
	var row ruleSyncDocument
	err := s.db.Collection(ruleSyncCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.ID != id || !row.valid() {
		return nil, errors.New("MongoDB returned invalid workspace receipt coordinates")
	}
	row.Value.SyncedAt = ruleTime(row.Value.SyncedAt, row.SyncedSubmillis)
	return &row.Value, nil
}
