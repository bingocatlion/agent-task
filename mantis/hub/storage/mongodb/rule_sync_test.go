// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func ruleSyncFixture() (storage.RuleSyncReport, []bson.D) {
	in := storage.RuleSyncReport{RuleSyncScope: storage.RuleSyncScope{Project: claimProject.Project, Machine: "fixture workstation",
		WorkspaceID: strings.Repeat("a", 64), Target: "codex"}, ExpectedRevision: new(int64(0)),
		RequestID: "sync-1", ManifestDigest: strings.Repeat("b", 64)}
	return in, []bson.D{findTasksReply(legacyRuleBindingCollection), findTasksReply(ruleSetBindingCollection),
		findTasksReply(ruleSetCollection), findTasksReply(ruleOverrideCollection)}
}

func TestMongoRuleSyncCommitsAndReplaysWorkspaceReport(t *testing.T) {
	in, rules := ruleSyncFixture()
	ok := mongoWriteAccepted()
	fences := claimFenceReplies()
	check := append(fences[:len(fences):len(fences)], findTasksReply(receiptCollection), findTasksReply(ruleSyncCollection))
	writes := append(slices.Clone(check), rules...)
	replies := append(slices.Clone(writes), ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	calls := 0
	render := func(_ context.Context, scope storage.RuleSyncScope, input storage.RuntimeRuleRendering) (string, error) {
		calls++
		if scope != in.RuleSyncScope || input.Variables.Project != claimProject.Project {
			t.Fatal("shared renderer received the wrong workspace scope")
		}
		return in.ManifestDigest, nil
	}
	result, err := store.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
	if err != nil || result.Revision != 1 || result.Principal != "agent" || result.ManifestDigest != in.ManifestDigest ||
		calls != 1 || len(*seen) != len(replies) || (*seen)[15].CommandName != "commitTransaction" {
		t.Fatalf("workspace receipt failed: %+v (%v), transactions %d", result, err, len(*seen))
	}
	saved := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[14].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*seen)[13].Command)
	changes := mongoUpdateFields(t, (*seen)[11].Command)
	if changes.Lookup("_id", "workspace").StringValue() != in.WorkspaceID ||
		changes.Lookup("_id", "principal").StringValue() != result.Principal || event.Value.Kind != "rule.synced" ||
		event.Value.Status != in.Target || saved.ID.Kind != "report_rule_sync" ||
		(*seen)[11].Command.Lookup("txnNumber").AsInt64() != (*seen)[14].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("workspace state, audit and original receipt were not persisted atomically")
	}
	t.Run("same request returns the original report without rerendering", func(t *testing.T) {
		replies := append(slices.Clone(fences), findTasksReply(receiptCollection, saved), ok)
		peer, seen := mockTaskStore(t, replies...)
		got, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
		if err != nil || got != result || calls != 1 || len(*seen) != len(replies) || (*seen)[6].CommandName != "commitTransaction" {
			t.Fatalf("sync result could not replay: %+v (%v)", got, err)
		}
	})
	t.Run("stale installed digest cannot be confirmed", func(t *testing.T) {
		other := in
		other.ManifestDigest = strings.Repeat("c", 64)
		peer, seen := mockTaskStore(t, append(slices.Clone(writes), ok)...)
		_, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", other, render)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 12 || (*seen)[11].CommandName != "abortTransaction" {
			t.Fatal("an obsolete manifest reached workspace state")
		}
	})
	t.Run("a failed receipt insert rolls back state and event", func(t *testing.T) {
		fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(slices.Clone(replies[:14]), fail, ok)...)
		got, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
		if err == nil || got.Revision != 0 || len(*seen) != 16 || (*seen)[15].CommandName != "abortTransaction" {
			t.Fatal("receipt failure left visible workspace state")
		}
	})
	t.Run("uncertain commit exposes a stable retry fault", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		rejected := append(slices.Clone(replies[:15]), unknown, ok)
		peer, seen := mockTaskStore(t, append(rejected, missingWorkerReceiptReplies()...)...)
		before := calls
		got, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		assertReadOnlyWorkerReceiptLookup(t, *seen, 16)
		if calls != before+1 {
			t.Fatal("workspace recovery rendered another manifest")
		}
		if got.Revision != 0 {
			t.Fatal("unconfirmed workspace state was returned")
		}
	})
	t.Run("report key cannot be reused with different inputs", func(t *testing.T) {
		other := in
		other.ManifestDigest = strings.Repeat("c", 64)
		peer, seen := mockTaskStore(t, append(slices.Clone(fences), findTasksReply(receiptCollection, saved), ok)...)
		_, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", other, render)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 7 || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("rebound request key reached the new workspace")
		}
	})
}

func TestMongoRuleSyncStatusIsFromCurrentProjectSnapshot(t *testing.T) {
	in, rules := ruleSyncFixture()
	p := keyForProject(claimProject)
	row := ruleSyncDocument{ID: ruleSyncID{Scope: p, Principal: "agent", Machine: in.Machine, Workspace: in.WorkspaceID, Target: in.Target},
		Value: storage.RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: "agent", Revision: 1, RequestID: in.RequestID,
			ManifestDigest: in.ManifestDigest, SyncedAt: claimTime}}
	fences := ruleCatalogReader(p)
	read := append(slices.Clone(fences), rules...)
	replies := append(slices.Clone(read), findTasksReply(ruleSyncCollection, row), mongoWriteAccepted())
	peer, seen := mockTaskStore(t, replies...)
	newDigest := strings.Repeat("c", 64)
	render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
		return newDigest, nil
	}
	got, err := peer.ReadRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in.RuleSyncScope, render)
	if err != nil || got.State != "out_of_date" || got.CanReport || got.CurrentDigest != newDigest || got.Receipt == nil ||
		got.Receipt.ManifestDigest != in.ManifestDigest || len(*seen) != len(replies) || (*seen)[9].CommandName != "commitTransaction" {
		t.Fatalf("unexpected stale workspace status: %+v (%v)", got, err)
	}
}

func TestMongoRuleSyncConfirmationFencesFloatingLegacyHead(t *testing.T) {
	in, rules := ruleSyncFixture()
	p := keyForProject(claimProject)
	id := legacyRuleID{Tenant: p.Tenant, Slug: "follow-up"}
	binding := legacyRuleBinding{ID: legacyRuleBindingID{Scope: p, Slug: id.Slug}}
	head := legacyRuleHead{ID: id, Version: 4, Created: claimTime}
	version := legacyRuleDocument{ID: legacyRuleVersionID{Rule: id, Version: 4}, Body: "Use the current checklist."}
	ok := mongoWriteAccepted()
	authority := append(claimFenceReplies()[:5:5], findTasksReply(receiptCollection), findTasksReply(ruleSyncCollection),
		findTasksReply(legacyRuleBindingCollection, binding))
	check := append(slices.Clone(authority), reflectMongoValue(head), findTasksReply(legacyRuleVersionCollection, version))
	replies := append(check, rules[1:]...)
	replies = append(replies, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	render := func(_ context.Context, _ storage.RuleSyncScope, rules storage.RuntimeRuleRendering) (string, error) {
		if len(rules.LegacyRules) != 1 || rules.LegacyRules[0].Version != 4 {
			t.Fatal("manifest ignored the fenced latest legacy revision")
		}
		return in.ManifestDigest, nil
	}
	out, err := store.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
	if err != nil || out.Revision != 1 || len(*seen) != len(replies) || (*seen)[17].CommandName != "commitTransaction" ||
		(*seen)[8].Command.Lookup("findAndModify").StringValue() != legacyRuleHeadCollection ||
		(*seen)[9].Command.Lookup("filter", "_id.version").AsInt64() != 4 {
		t.Fatalf("legacy rule could advance while confirming its manifest: %+v (%v)", out, err)
	}
	t.Run("a failed head fence prevents acknowledging a stale manifest", func(t *testing.T) {
		bad := head
		bad.ID.Tenant = "foreign"
		peer, seen := mockTaskStore(t, append(slices.Clone(authority), reflectMongoValue(bad), ok)...)
		_, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
		if err == nil || len(*seen) != 10 || (*seen)[9].CommandName != "abortTransaction" {
			t.Fatal("unverified legacy head reached report confirmation")
		}
	})
}

func TestMongoRuleSyncValidationAndReportFailureBoundaries(t *testing.T) {
	in, rules := ruleSyncFixture()
	p := keyForProject(claimProject)
	ok := mongoWriteAccepted()
	fail := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
	fences := claimFenceReplies()
	cmd := receiptID{Scope: p, Principal: "agent", Kind: ruleSyncCommand, Request: in.RequestID}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	badReceipt := taskResultReceipt{ID: cmd, Count: 1, Fingerprint: digestCredential(string(raw)), Body: []byte(`{}`)}
	scoped := makeRuleSyncID(p, "agent", in.RuleSyncScope)
	current := ruleSyncDocument{ID: scoped, Value: storage.RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: "agent",
		Revision: 4, ManifestDigest: in.ManifestDigest, RequestID: "other-request", SyncedAt: claimTime}}
	badState := current
	badState.ID.Scope.Tenant = "foreign"
	confirmed := append(slices.Clone(fences), findTasksReply(receiptCollection), findTasksReply(ruleSyncCollection))
	write := append(slices.Clone(confirmed), rules...)
	render := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
		return in.ManifestDigest, nil
	}
	for _, tc := range []struct {
		name, code string
		replies    []bson.D
	}{
		{"disabled credential", "UNAUTHORIZED", []bson.D{reflectMongoValue(nil), ok}},
		{"read only principal", "FORBIDDEN", append(claimFenceReplies()[:2:2], reflectMongoValue(bson.M{"scope": "read"}), ok)},
		{"missing project", "NOT_FOUND", append(slices.Clone(fences[:3]), reflectMongoValue(nil), ok)},
		{"foreign project returned from fence", "", append(slices.Clone(fences[:3]), reflectMongoValue(projectState{ID: badState.ID.Scope, LeaseClock: claimTime}), ok)},
		{"credential expired while acquiring write fence", "UNAUTHORIZED", append(slices.Clone(fences[:4]), findTasksReply(credentialCollection), ok)},
		{"malformed saved receipt", "", append(slices.Clone(fences), findTasksReply(receiptCollection, badReceipt), ok)},
		{"workspace lookup fails", "", append(slices.Clone(confirmed[:6]), fail, ok)},
		{"workspace lookup returns foreign row", "", append(slices.Clone(confirmed[:6]), findTasksReply(ruleSyncCollection, badState), ok)},
		{"workspace updated since last read", "VERSION_CONFLICT", append(slices.Clone(confirmed[:6]), findTasksReply(ruleSyncCollection, current), ok)},
		{"current rule fetch fails", "", append(slices.Clone(confirmed), fail, ok)},
		{"workspace state write fails", "", append(slices.Clone(write), fail, ok)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer, seen := mockTaskStore(t, tc.replies...)
			got, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, render)
			if err == nil || got.Revision != 0 || len(*seen) != len(tc.replies) ||
				(*seen)[len(*seen)-1].CommandName != "abortTransaction" {
				t.Fatalf("workspace report crossed a failed safety check: %+v (%v), commands %d", got, err, len(*seen))
			}
			if tc.code != "" {
				assertClaimFault(t, err, tc.code)
			}
		})
	}
	t.Run("invalid reports cannot begin a transaction", func(t *testing.T) {
		peer, seen := mockTaskStore(t)
		invalid := in
		invalid.ExpectedRevision = nil
		_, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", invalid, render)
		assertClaimFault(t, err, "VALIDATION")
		invalidScope := in.RuleSyncScope
		invalidScope.Target, invalidScope.ClaudeMode = "claude", "unknown"
		_, err = peer.ReadRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", invalidScope, render)
		assertClaimFault(t, err, "VALIDATION")
		if len(*seen) != 0 {
			t.Fatal("invalid workspace input attempted database operations")
		}
	})
	t.Run("computed renderer digest must be canonical", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(write), ok)...)
		bad := func(context.Context, storage.RuleSyncScope, storage.RuntimeRuleRendering) (string, error) {
			return "not a digest", nil
		}
		got, err := peer.WriteRuntimeRuleSync(t.Context(), claimProject, "fixture-worker", in, bad)
		if err == nil || got.Revision != 0 || len(*seen) != 12 || (*seen)[11].CommandName != "abortTransaction" {
			t.Fatal("invalid renderer output was used as receipt")
		}
	})
}
