// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package scylladb

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

// TestScyllaRuntimeArchiveStagesInPostgres projects records produced by native runtime commands.
func TestScyllaRuntimeArchiveStagesInPostgres(t *testing.T) {
	ctx := t.Context()
	query, target := postgresStageFixture(t, "MANTIS_POSTGRES_SCYLLA_ARCHIVE_TEST_DSN", "scylla-archive-transfer")

	source := &TenantStore{db: newProtectionTestBackend()}
	key, followingProject := setupRuntimeFixture(t, source)
	newProject := storage.ProjectKey{Tenant: key.Tenant, Project: "receipt-project"}
	projectCommand := storage.ProjectCreationCommand{
		Project: storage.RuntimeProject{ID: newProject.Project, UnblockOn: "done"}, RequestID: "archived-project-creation",
	}
	projectOriginal, err := source.CreateRuntimeProjectWithReceipt(ctx, newProject, testOwnerBearer, projectCommand)
	if err != nil {
		t.Fatal(err)
	}
	creation := storage.RuntimeAgentCreation{RuntimeAgentDraft: storage.RuntimeAgentDraft{ProjectKey: followingProject,
		OwnerCredential: testOwnerBearer, ID: "archived-reviewer", Name: "Archived reviewer", Scope: "read", Reviewer: true,
		Credential: "fixture-original-archived-reviewer-credential"}, RequestID: "archive-creation"}
	created, err := source.CreateRuntimeAgentWithReceipt(ctx, creation)
	if err != nil || created.Token == "" {
		t.Fatalf("ScyllaDB creation fixture failed: %v", err)
	}
	grantChange := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: followingProject.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, RequestID: "archived-project-grant"}
	grantInput := storage.AgentProjectGrant{Scope: "read", Enabled: true}
	historicalGrant, err := source.PutRuntimeProjectGrant(ctx, grantChange, grantInput, 0)
	if err != nil {
		t.Fatal(err)
	}
	grantRevoke := grantChange
	grantRevoke.RequestID = "archived-project-grant-revoke"
	currentGrant, err := source.PutRuntimeProjectGrant(ctx, grantRevoke, storage.AgentProjectGrant{}, historicalGrant.Version)
	if err != nil {
		t.Fatal(err)
	}
	draft := checklistImport(t, key, "deploy", "- [ ] 1.1 Deploy\n- [ ] 1.2 Track\n", false)
	draft.RequestID = "archived-checklist-import"
	tasks, err := source.ImportRuntimePlan(ctx, draft)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("source import failed: %v", err)
	}
	var review storage.TaskReview
	var approved storage.TaskReviewResult
	var handoff storage.TaskHandoff
	var submitted storage.TaskHandoffResult
	for i, task := range tasks {
		access := storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer}
		lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer})
		if err != nil || lease == nil {
			t.Fatalf("source review fixture claim failed: %v", err)
		}
		handoff = storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access, ClaimToken: lease.Token,
			LeaseGeneration: lease.LeaseGeneration}, Note: "ready", ToStatus: "review", ClaimNext: i == len(tasks)-1, RequestID: "submit-" + task.ID}
		submitted, err = source.Handoff(ctx, handoff)
		if err != nil {
			t.Fatal(err)
		}
		review = storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testOwnerBearer},
			Revision: submitted.SubmissionRevision, Verdict: "approve", RequestID: "approve-" + task.ID}
		approved, err = source.Review(ctx, review)
		if err != nil {
			t.Fatalf("source review %d failed: %v", i, err)
		}
	}
	writebackAccess := storage.TaskWritebackAccess{ProjectKey: key, Change: draft.Change, Credential: testOwnerBearer}
	pending, err := source.PendingWriteback(ctx, writebackAccess)
	if err != nil || len(pending) != 2 {
		t.Fatalf("source outbox fixture failed: %v", err)
	}
	var confirm storage.ApprovedTask
	for _, item := range pending {
		if item.TaskID == tasks[1].ID {
			confirm = item
		}
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: writebackAccess, ConfirmationID: "confirmed",
		FileSHA256: strings.Repeat("d", 64), Outcome: "confirmed", Tasks: []storage.ApprovedTask{confirm}}
	confirmation, err := source.RecordWriteback(ctx, report)
	if err != nil || confirm.TaskID == "" {
		t.Fatalf("source confirmation fixture failed: %v", err)
	}
	create := taskBatch(key, testAgentBearer, "created-once")
	drafts, err := source.CreateRuntimeTasks(ctx, create)
	if err != nil || len(drafts) != 1 {
		t.Fatalf("source task command failed: %v", err)
	}
	active := drafts[0]
	claimCommand := storage.TaskClaimCommand{ProjectKey: key, TaskID: active.ID, RequestID: "active-claim", Credential: testAgentBearer}
	claim, err := source.Claim(ctx, claimCommand)
	if err != nil || claim == nil {
		t.Fatalf("source claim failed: %v", err)
	}
	emptyCommand := storage.TaskClaimCommand{ProjectKey: key, Labels: []string{"no-matches"},
		RequestID: "empty-claim", Credential: testAgentBearer}
	noLease, err := source.Claim(ctx, emptyCommand)
	if err != nil || noLease != nil {
		t.Fatalf("source empty claim fixture failed: %v", err)
	}
	command := storage.RuntimeTaskCheckpoint{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: key, TaskID: active.ID, Credential: testAgentBearer}, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration},
		Snapshot: storage.TaskSnapshot{NextStep: "Continue verification"}, RequestID: "checkpoint", InputSHA256: strings.Repeat("b", 64)}
	saved, err := source.SaveRuntimeTaskCheckpoint(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	heartbeat := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: command.ActiveTaskLease, Progress: "Verified"},
		RequestID: "heartbeat-original", InputSHA256: strings.Repeat("c", 64)}
	renewed, err := source.HeartbeatRuntimeTask(ctx, heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	repo := linkTestRepository(t, source, key)
	bindings, err := source.ListRuntimeRepositories(ctx, key, testOwnerBearer, repo.RepositoryID)
	if err != nil || len(bindings) != 1 {
		t.Fatalf("repository lookup failed: %v", err)
	}
	link := storage.RepositoryLinkCommand{Binding: bindings[0], RequestID: "archive-repository-link"}
	if linked, err := source.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, link); err != nil || linked != link.Binding {
		t.Fatalf("repository binding fixture failed: %v", err)
	}
	refPolicy := storage.RefPolicyCommand{RequestID: "archived-ref-policy",
		Policy: storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {"dev", "main"}}}}
	originalPolicy, err := source.ApplyRuntimeRefPolicy(ctx, repo, testOwnerBearer, refPolicy)
	if err != nil {
		t.Fatal(err)
	}
	newPolicy, err := source.ReplaceRuntimeRefPolicy(ctx, repo, testOwnerBearer,
		storage.RuntimeRefPolicy{Version: 1, Mode: "restricted", Grants: map[string][]string{"agent": {"main"}}})
	if err != nil {
		t.Fatal(err)
	}
	publishedBranch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("d", 40)}
	if _, err := source.PublishRuntimeBranchInventory(ctx, repo, testOwnerBearer, 0, publishedBranch.Name,
		[]storage.RepositoryBranch{publishedBranch}); err != nil {
		t.Fatal(err)
	}

	const ruleSlug = "archive-policy"
	if _, err := source.CreateRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer,
		storage.RuleSetInput{Slug: ruleSlug, Name: "Archived policy"}, `{"team":"qa"}`); err != nil {
		t.Fatal(err)
	}
	zero := 0
	file := storage.RuleFileInput{RuleSet: ruleSlug, LogicalPath: "AGENTS.md", Target: "all", MergeMode: "append",
		Body: "Verify the original release.", ExpectedVersion: &zero}
	if _, err := source.WriteRuntimeRuleFile(ctx, key.Tenant, testOwnerBearer, file, "[]", false); err != nil {
		t.Fatal(err)
	}
	ruleInput := storage.RuleSetReleaseInput{RuleSet: ruleSlug, ExpectedRelease: &zero, RequestID: "archive-rule-once"}
	ruleFingerprint := strings.Repeat("c", 64)
	ruleRelease, err := source.ReleaseRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, ruleInput, "{}", ruleFingerprint)
	if err != nil {
		t.Fatal(err)
	}
	const editorID, previousEditor = "rule-editor", "archive-original-rule-editor-secret"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer,
		Credential: previousEditor, ID: editorID, Name: "Rule editor", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	startGrant, firstGrant := int64(0), int64(1)
	enabled, disabled := true, false
	subject := storage.RuleGrantActor{Project: key.Project, AgentID: editorID}
	draftGrant := storage.RuleGrantInput{RuleGrantActor: subject, Resource: storage.RuleSetResource, ResourceID: ruleSlug,
		Action: storage.EditRuleDraft, Channel: storage.CredentialChannelMCP, Enabled: &enabled, ExpectedVersion: &startGrant}
	overrideGrant := storage.RuleGrantInput{RuleGrantActor: subject, Resource: storage.ProjectRuleResource, ResourceID: key.Project,
		Action: storage.EditRuleOverride, Channel: storage.CredentialChannelREST, Enabled: &enabled, ExpectedVersion: &startGrant}
	for _, input := range []storage.RuleGrantInput{draftGrant, overrideGrant} {
		if _, err := source.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, input); err != nil {
			t.Fatal(err)
		}
	}
	editor, err := source.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project,
		AgentID: editorID, OwnerCredential: testOwnerBearer, NewCredential: "archive-rotated-rule-editor-secret",
		Lifetime: time.Hour, Grace: time.Minute})
	if err != nil || editor.PreviousExpiresAt == nil {
		t.Fatalf("could not rotate delegated editor: %v", err)
	}
	overrideGrant.Enabled, overrideGrant.ExpectedVersion = &disabled, &firstGrant
	if _, err := source.WriteRuntimeRuleGrant(ctx, key.Tenant, testOwnerBearer, overrideGrant); err != nil {
		t.Fatal(err)
	}
	editorMCP := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	editorREST := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	one := 1
	file.Body, file.ExpectedVersion = "Draft edited after publication.", &one
	latestRuleFile, err := source.WriteRuntimeRuleFile(editorMCP, key.Tenant, editor.Token, file, "[]", false)
	if err != nil {
		t.Fatal(err)
	}
	binding := storage.RuleSetBinding{Project: key.Project, RuleSet: ruleSlug, PinnedRelease: &one, Priority: 5}
	recordedBinding := binding
	recordedBinding.RequestID = "archived-rule-binding-edit"
	if _, err := source.SetRuntimeRuleBinding(ctx, key.Tenant, testOwnerBearer, recordedBinding, false); err != nil {
		t.Fatal(err)
	}
	follow := storage.RuleSetBinding{Project: key.Project, RuleSet: ruleSlug, RepositoryID: repo.RepositoryID, Priority: 8}
	if _, err := source.SetRuntimeRuleBinding(ctx, key.Tenant, testOwnerBearer, follow, false); err != nil {
		t.Fatal(err)
	}

	varInput := storage.ProjectRuleVariablesInput{Project: key.Project, Name: "Archive project", ExpectedRevision: &zero}
	recordedVars := varInput
	recordedVars.RequestID = "archived-rule-variables-edit"
	sourceVars, err := source.WriteRuntimeRuleVariables(ctx, key, testOwnerBearer, recordedVars, `{"suite":"ship"}`)
	if err != nil {
		t.Fatal(err)
	}
	override := storage.RuleOverrideInput{Project: key.Project, LogicalPath: "AGENTS.md", Target: "all", MergeMode: "replace",
		Body: "Run {{ suite }} checks.", ExpectedVersion: &zero}
	if _, err := source.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, override, true); err != nil {
		t.Fatal(err)
	}
	removal := override
	removal.RepositoryID, removal.MergeMode, removal.Body = repo.RepositoryID, "remove", ""
	if _, err := source.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, removal, false); err != nil {
		t.Fatal(err)
	}

	const legacySlug, literal = "archive-checklist", "Keep {{ literal }} unchanged.\r\n"
	legacyFirst, err := source.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: legacySlug, Body: literal})
	if err != nil {
		t.Fatal(err)
	}
	legacyLatest, err := source.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: legacySlug, Body: "Use the revised checklist."})
	if err != nil {
		t.Fatal(err)
	}
	legacyPin := storage.RuleBinding{Project: key.Project, Slug: legacySlug, Version: &legacyFirst.Version, Priority: 8}
	if _, err := source.BindRuntimeLegacyRule(ctx, key, testOwnerBearer, legacyPin); err != nil {
		t.Fatal(err)
	}
	legacyFollow := storage.RuleBinding{Project: followingProject.Project, Slug: legacySlug}
	if _, err := source.BindRuntimeLegacyRule(ctx, followingProject, testOwnerBearer, legacyFollow); err != nil {
		t.Fatal(err)
	}

	sourceRules, err := source.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, repo.RepositoryID, active.ID, "codex")
	if err != nil || len(sourceRules.Blocks) != 4 || !reflect.DeepEqual(sourceRules.LegacyRules, []storage.Rule{legacyFirst}) || sourceRules.DefaultBranch != publishedBranch.Name {
		t.Fatalf("could not render source bindings and overrides: %+v %v", sourceRules, err)
	}

	syncScope := storage.RuleSyncScope{Project: key.Project, RepositoryID: repo.RepositoryID,
		Machine: "migration-mac", WorkspaceID: strings.Repeat("c", 64), Target: "claude", ClaudeMode: "inline"}
	beforeSync, err := source.ReadRuntimeRuleSync(ctx, key, testAgentBearer, syncScope, testRuleSyncManifest)
	if err != nil {
		t.Fatal(err)
	}
	initialSync := storage.RuleSyncReport{RuleSyncScope: syncScope, ExpectedRevision: &startGrant,
		RequestID: "sync-before-move", ManifestDigest: beforeSync.CurrentDigest}
	firstSync, err := source.WriteRuntimeRuleSync(ctx, key, testAgentBearer, initialSync, testRuleSyncManifest)
	if err != nil {
		t.Fatal(err)
	}
	latestSync := initialSync
	latestSync.ClaudeMode, latestSync.ExpectedRevision, latestSync.RequestID = "import", &firstGrant, "sync-import-before-move"
	currentSync, err := source.ReadRuntimeRuleSync(ctx, key, testAgentBearer, latestSync.RuleSyncScope, testRuleSyncManifest)
	if err != nil {
		t.Fatal(err)
	}
	latestSync.ManifestDigest = currentSync.CurrentDigest
	savedSync, err := source.WriteRuntimeRuleSync(ctx, key, testAgentBearer, latestSync, testRuleSyncManifest)
	if err != nil {
		t.Fatal(err)
	}
	revocation := storage.RuntimeCredentialChange{Tenant: key.Tenant, AgentID: editorID, OwnerCredential: testOwnerBearer,
		NewCredential: "archive-obsolete-device-credential", Label: "Obsolete device", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	obsolete, err := source.IssueRuntimeCredential(ctx, revocation)
	if err != nil {
		t.Fatal(err)
	}
	revocation.TokenID, revocation.RequestID = obsolete.TokenID, "archive-device-revocation"
	if err := source.RevokeRuntimeCredential(ctx, revocation); err != nil {
		t.Fatal(err)
	}

	freeze, err := source.BeginTenantWriteFreeze(ctx, key.Tenant, "archive")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}

	stage, err := target.StageScyllaCutover(ctx, freeze.ID, projection)
	if err != nil || stage.ScyllaSource == nil || stage.ScyllaSource.Root != archive.Root || stage.ScyllaSource.ArchiveSHA256 != archive.ManifestSHA256 ||
		stage.Copied["tasks"] != 3 || stage.Copied["task_checkpoint_versions"] < 1 || stage.Copied["writeback_outbox"] != 1 ||
		stage.Copied["scylla_claim_receipts"] != 3 || stage.Copied["scylla_task_receipts"] != 7 ||
		stage.Copied["scylla_writeback_receipts"] != 1 || stage.Copied["repository_ref_policy_receipts"] != 1 || stage.Deferred["claim-receipts"] != 0 ||
		stage.Copied["repository_link_receipts"] != 1 ||
		stage.Copied["checklist_import_receipts"] != 2 || stage.Copied["provisioning_receipts"] != 1 ||
		stage.Copied["rule_project_edit_receipts"] != 2 ||
		stage.Copied["rule_sets"] != 1 || stage.Copied["rule_file_versions"] != 2 || stage.Copied["rule_set_releases"] != 1 ||
		stage.Copied["rule_set_release_files"] != 1 || stage.Copied["project_rule_sets"] != 2 ||
		stage.Copied["project_rule_overrides"] != 2 || stage.Copied["rule_grants"] != 2 ||
		stage.Copied["rules"] != 2 || stage.Copied["rule_bindings"] != 2 ||
		stage.Copied["credential_lifecycle_receipts"] != 4 ||
		stage.Copied["rule_sync_states"] != 1 || stage.Copied["rule_sync_command_receipts"] != 2 ||
		stage.Deferred["command-receipts"] != 0 || stage.Deferred["writeback-receipts"] != 0 {
		t.Fatalf("native source stage missed a business record or its deferred protocol: %+v %v", stage, err)
	}
	verifyReceiptStageUpgrade(t, ctx, query, target, projection, freeze.ID, stage)
	if got, err := target.SetRuntimeRuleBinding(ctx, key.Tenant, testOwnerBearer, recordedBinding, false); err != nil || !reflect.DeepEqual(got, binding) {
		t.Fatalf("PostgreSQL changed the ScyllaDB binding receipt: %+v (%v)", got, err)
	}
	if got, err := target.WriteRuntimeRuleVariables(ctx, key, testOwnerBearer, recordedVars, `{"suite":"ship"}`); err != nil || !reflect.DeepEqual(got, sourceVars) {
		t.Fatalf("PostgreSQL changed the ScyllaDB variables receipt: %+v (%v)", got, err)
	}
	if original, err := target.CreateRuntimeProjectWithReceipt(ctx, newProject, testOwnerBearer, projectCommand); err != nil || original != projectOriginal {
		t.Fatalf("PostgreSQL did not recover the original ScyllaDB project: %+v (%v)", original, err)
	}
	if replayed, err := target.ImportRuntimePlan(ctx, draft); err != nil || len(replayed) != 2 || replayed[0].ID != tasks[0].ID || replayed[0].Status != "todo" {
		t.Fatalf("PostgreSQL changed the original checklist import response: %+v (%v)", replayed, err)
	}
	creation.ID, creation.Credential = "different-generated-id", "different-generated-credential"
	if replayed, err := target.CreateRuntimeAgentWithReceipt(ctx, creation); err != nil || replayed.Actor != created.Actor ||
		replayed.Token != created.Token || !replayed.Expires.Equal(created.Expires) {
		t.Fatalf("PostgreSQL changed the original ScyllaDB creation response: %v", err)
	}
	if replayed, err := target.PutRuntimeProjectGrant(ctx, grantChange, grantInput, 0); err != nil || replayed != historicalGrant {
		t.Fatalf("PostgreSQL changed the historical ScyllaDB grant reply: %+v (%v)", replayed, err)
	}
	if replayed, err := target.PutRuntimeProjectGrant(ctx, grantRevoke, storage.AgentProjectGrant{}, historicalGrant.Version); err != nil || replayed != currentGrant {
		t.Fatalf("PostgreSQL changed the historical ScyllaDB revocation reply: %+v (%v)", replayed, err)
	}
	grantInput.Scope = "admin"
	_, err = target.PutRuntimeProjectGrant(ctx, grantChange, grantInput, 0)
	assertRuntimeFault(t, err, "CONFLICT")
	grants, err := target.ListRuntimeProjectGrants(ctx, grantChange)
	if err != nil || len(grants) != 2 || grants[1] != currentGrant || grants[1].Enabled {
		t.Fatalf("replay restored revoked ScyllaDB access: %+v (%v)", grants, err)
	}
	if linked, err := target.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, link); err != nil || linked != link.Binding {
		t.Fatalf("repository link did not replay in the PostgreSQL staging target: %v", err)
	}
	link.Binding.OpenSpecRoot = "alternate"
	_, err = target.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, link)
	assertRuntimeFault(t, err, "CONFLICT")
	if err := target.RevokeRuntimeCredential(ctx, revocation); err != nil {
		t.Fatalf("PostgreSQL did not reconcile the ScyllaDB revocation: %v", err)
	}
	changedRevocation := revocation
	changedRevocation.TokenID = editor.TokenID
	assertRuntimeFault(t, target.RevokeRuntimeCredential(ctx, changedRevocation), "CONFLICT")
	_, err = target.AuthenticateRuntime(ctx, key.Tenant, obsolete.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	stagedSync, err := target.ReadRuntimeRuleSync(ctx, key, testAgentBearer, latestSync.RuleSyncScope, testRuleSyncManifest)
	if err != nil || stagedSync.Receipt == nil || *stagedSync.Receipt != savedSync || stagedSync.State != "current" {
		t.Fatalf("PostgreSQL did not adopt the current workspace receipt: %+v %v", stagedSync, err)
	}
	replayedSync, err := target.WriteRuntimeRuleSync(ctx, key, testAgentBearer, initialSync, testRuleSyncManifest)
	assertSourceReplay(t, "original workspace sync", replayedSync, firstSync, err)
	replayedSync, err = target.WriteRuntimeRuleSync(ctx, key, testAgentBearer, latestSync, testRuleSyncManifest)
	assertSourceReplay(t, "latest workspace sync", replayedSync, savedSync, err)
	changedSync := initialSync
	changedSync.ManifestDigest = latestSync.ManifestDigest
	_, err = target.WriteRuntimeRuleSync(ctx, key, testAgentBearer, changedSync, testRuleSyncManifest)
	assertRuntimeFault(t, err, "CONFLICT")
	uncommittedSync := latestSync
	uncommittedSync.ExpectedRevision, uncommittedSync.RequestID = &savedSync.Revision, "sync-after-staging"
	_, err = target.WriteRuntimeRuleSync(ctx, key, testAgentBearer, uncommittedSync, testRuleSyncManifest)
	assertRuntimeFault(t, err, "STORAGE_FROZEN")
	var matches bool
	err = query.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM mantis.tasks WHERE id=$1 AND status='doing' AND lease_generation=$2 AND claim_digest=$3)
		AND EXISTS(SELECT 1 FROM mantis.task_checkpoints WHERE task_id=$1 AND payload->>'next_step'='Continue verification')
		AND EXISTS(SELECT 1 FROM mantis.writeback_outbox WHERE task_id=$4 AND submission_revision=$5)
		AND EXISTS(SELECT 1 FROM mantis.tasks WHERE id=$4 AND source='openspec' AND status='done'
			AND NOT spec_synced AND fingerprint=$6 AND submitted_by='agent')`,
		active.ID, claim.LeaseGeneration, contentRef([]byte(claim.Token)), tasks[0].ID, submitted.SubmissionRevision,
		pending[0].Fingerprint).Scan(&matches)
	if err != nil || !matches {
		t.Fatalf("PostgreSQL rows differ from the native source: %v", err)
	}
	replayClaim, err := target.TaskClaims().Claim(ctx, claimCommand)
	assertSourceReplay(t, "claim", replayClaim, claim, err)
	replayEmpty, err := target.TaskClaims().Claim(ctx, emptyCommand)
	assertSourceReplay(t, "empty claim", replayEmpty, noLease, err)
	replayCreate, err := target.CreateRuntimeTasks(ctx, create)
	assertSourceReplay(t, "create", replayCreate, drafts, err)
	replayCheckpoint, err := target.SaveRuntimeTaskCheckpoint(ctx, command)
	assertSourceReplay(t, "checkpoint", replayCheckpoint, saved, err)
	replayHeartbeat, err := target.HeartbeatRuntimeTask(ctx, heartbeat)
	assertSourceReplay(t, "heartbeat", replayHeartbeat, renewed, err)
	heartbeat.InputSHA256 = strings.Repeat("f", 64)
	_, err = target.HeartbeatRuntimeTask(ctx, heartbeat)
	assertRuntimeFault(t, err, "CONFLICT")
	replayReview, err := target.TaskReviews().Review(ctx, review)
	assertSourceReplay(t, "review", replayReview, approved, err)
	replayHandoff, err := target.TaskLeases().Handoff(ctx, handoff)
	assertSourceReplay(t, "handoff", replayHandoff, submitted, err)
	replayWriteback, err := target.TaskReviews().RecordWriteback(ctx, report)
	assertSourceReplay(t, "writeback", replayWriteback, confirmation, err)
	replayedPolicy, err := target.ApplyRuntimeRefPolicy(ctx, repo, testOwnerBearer, refPolicy)
	assertSourceReplay(t, "ref policy", replayedPolicy, originalPolicy, err)
	currentPolicy, err := target.ReadRuntimeRefPolicy(ctx, repo, testOwnerBearer)
	assertSourceReplay(t, "current ref policy", currentPolicy, newPolicy, err)
	replayedRelease, err := target.ReleaseRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, ruleInput, "{}", ruleFingerprint)
	assertSourceReplay(t, "rule release", replayedRelease, ruleRelease, err)
	currentRule, err := target.ReadRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, storage.RuleSetQuery{RuleSet: ruleSlug, Draft: true})
	if err != nil || len(currentRule.Files) != 1 || currentRule.Files[0].Body != latestRuleFile.Body || currentRule.Files[0].Author != editorID {
		t.Fatalf("staged rule draft did not retain the later edit: %v", err)
	}
	identity, canDraft, canOverride, err := target.ReadRuntimeRuleGrantsForDiscovery(editorMCP, key.Tenant, editor.Token)
	if err != nil || identity.ID != editorID || !canDraft || canOverride {
		t.Fatalf("staging did not preserve discovery for the current editor: %+v %t %t %v", identity, canDraft, canOverride, err)
	}
	_, canDraft, canOverride, err = target.ReadRuntimeRuleGrantsForDiscovery(editorMCP, key.Tenant, previousEditor)
	if err != nil || canDraft || canOverride {
		t.Fatalf("staging let the previous primary discover a delegated tool: %t %t %v", canDraft, canOverride, err)
	}
	editorDraft, err := target.ReadRuntimeRuleSet(editorMCP, key.Tenant, editor.Token, storage.RuleSetQuery{RuleSet: ruleSlug, Draft: true})
	if err != nil || !reflect.DeepEqual(editorDraft, currentRule) {
		t.Fatalf("staged editor could not read delegated draft: %+v %v", editorDraft, err)
	}
	_, err = target.ReadRuntimeRuleSet(editorMCP, key.Tenant, previousEditor, storage.RuleSetQuery{RuleSet: ruleSlug, Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = target.ReadRuntimeRuleSet(editorREST, key.Tenant, editor.Token, storage.RuleSetQuery{RuleSet: ruleSlug, Draft: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = target.ReadRuntimeRuleOverride(editorREST, key, editor.Token, storage.RuleOverrideQuery{
		Project: key.Project, LogicalPath: override.LogicalPath, Target: override.Target})
	assertRuntimeFault(t, err, "FORBIDDEN")
	sourceGrants, err := source.ListRuntimeRuleGrants(ctx, key.Tenant, testOwnerBearer, subject)
	if err != nil || len(sourceGrants) != 2 {
		t.Fatalf("could not read original grant revisions: %+v %v", sourceGrants, err)
	}
	targetGrants, err := target.ListRuntimeRuleGrants(ctx, key.Tenant, testOwnerBearer, subject)
	if err != nil || !reflect.DeepEqual(targetGrants, sourceGrants) {
		t.Fatalf("staging lost grant versions: %+v %v", targetGrants, err)
	}
	file.ExpectedVersion = &latestRuleFile.Version
	_, err = target.WriteRuntimeRuleFile(editorMCP, key.Tenant, editor.Token, file, "[]", false)
	assertRuntimeFault(t, err, "STORAGE_FROZEN")

	frozenRule, err := target.ReadRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, storage.RuleSetQuery{RuleSet: ruleSlug, Release: 1})
	if err != nil || len(frozenRule.Files) != 1 || frozenRule.Files[0].Body != "Verify the original release." || frozenRule.DefaultVars["team"] != "qa" {
		t.Fatalf("staged rule release did not retain published bytes and defaults: %v", err)
	}
	ruleScope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo.RepositoryID}
	visible, err := target.ReadRuntimeRuleSet(ctx, key.Tenant, testAgentBearer, storage.RuleSetQuery{RuleSetScope: ruleScope, RuleSet: ruleSlug})
	if err != nil || visible.RepositoryID != repo.RepositoryID || visible.Priority != follow.Priority ||
		len(visible.Files) != 1 || visible.Files[0].Body != frozenRule.Files[0].Body {
		t.Fatalf("staged rule bindings did not preserve scoped agent reads: %+v %v", visible, err)
	}
	management, err := target.ReadRuntimeRuleManagement(ctx, key, testOwnerBearer, "")
	if err != nil || !reflect.DeepEqual(management.Bindings, []storage.RuleSetBinding{binding}) {
		t.Fatalf("staged project pin did not preserve the expected binding: %+v %v", management.Bindings, err)
	}
	management, err = target.ReadRuntimeRuleManagement(ctx, key, testOwnerBearer, repo.RepositoryID)
	if err != nil || !reflect.DeepEqual(management.Bindings, []storage.RuleSetBinding{follow}) {
		t.Fatalf("staged repository follower did not preserve the expected binding: %+v %v", management.Bindings, err)
	}

	targetRules, err := target.ReadRuntimeRuleRendering(ctx, key, testAgentBearer, repo.RepositoryID, active.ID, "codex")
	if err != nil || targetRules.DefaultBranch != sourceRules.DefaultBranch ||
		!reflect.DeepEqual(targetRules.LegacyRules, sourceRules.LegacyRules) ||
		!reflect.DeepEqual(targetRules.Blocks, sourceRules.Blocks) || !reflect.DeepEqual(targetRules.Variables, sourceRules.Variables) {
		t.Fatalf("source and target rendering inputs diverge: source=%+v target=%+v err=%v", sourceRules, targetRules, err)
	}

	followingRules, err := target.ReadRuntimeRuleRendering(ctx, followingProject, testOwnerBearer, "", "", "claude")
	if err != nil || !reflect.DeepEqual(followingRules.LegacyRules, []storage.Rule{legacyLatest}) {
		t.Fatalf("staging did not preserve the legacy following binding: %+v %v", followingRules.LegacyRules, err)
	}
	sourceRefs, err := source.ReadRuntimeRuleReferences(ctx, key, testAgentBearer)
	if err != nil || len(sourceRefs) != 2 || sourceRefs[0].Slug != legacySlug || sourceRefs[0].Version != 1 {
		t.Fatalf("invalid source rule reference fixture: %+v %v", sourceRefs, err)
	}
	targetRefs, err := target.ReadRuntimeRuleReferences(ctx, key, testAgentBearer)
	if err != nil || !reflect.DeepEqual(targetRefs, sourceRefs) {
		t.Fatalf("staged startup references differ: source=%+v target=%+v err=%v", sourceRefs, targetRefs, err)
	}
	_, err = target.PublishRuntimeLegacyRule(ctx, key.Tenant, testOwnerBearer, storage.RuleInput{Slug: legacySlug, Body: "Wait for activation."})
	assertRuntimeFault(t, err, "STORAGE_FROZEN")

	targetVars, err := target.ReadRuntimeRuleVariables(ctx, key, testOwnerBearer)
	if err != nil || !reflect.DeepEqual(targetVars, sourceVars) {
		t.Fatalf("staged project variable revision differs: source=%+v target=%+v err=%v", sourceVars, targetVars, err)
	}
	overrideQuery := storage.RuleOverrideQuery{Project: key.Project, RepositoryID: repo.RepositoryID, LogicalPath: removal.LogicalPath, Target: "all"}
	sourceRemoval, err := source.ReadRuntimeRuleOverride(ctx, key, testOwnerBearer, overrideQuery)
	if err != nil {
		t.Fatal(err)
	}
	targetRemoval, err := target.ReadRuntimeRuleOverride(ctx, key, testOwnerBearer, overrideQuery)
	if err != nil || !reflect.DeepEqual(targetRemoval, sourceRemoval) {
		t.Fatalf("staged removal differs: source=%+v target=%+v err=%v", sourceRemoval, targetRemoval, err)
	}
	varInput.ExpectedRevision = &one
	_, err = target.WriteRuntimeRuleVariables(ctx, key, testOwnerBearer, varInput, "{}")
	assertRuntimeFault(t, err, "STORAGE_FROZEN")
	removal.ExpectedVersion = &one
	_, err = target.WriteRuntimeRuleOverride(ctx, key, testOwnerBearer, removal, false)
	assertRuntimeFault(t, err, "STORAGE_FROZEN")

	newRelease := storage.RuleSetReleaseInput{RuleSet: ruleSlug, ExpectedRelease: &one, RequestID: "must-wait-for-activation"}
	_, err = target.ReleaseRuntimeRuleSet(ctx, key.Tenant, testOwnerBearer, newRelease, "{}", strings.Repeat("e", 64))
	assertRuntimeFault(t, err, "STORAGE_FROZEN")
	command.Snapshot.NextStep = "different"
	_, err = target.SaveRuntimeTaskCheckpoint(ctx, command)
	assertRuntimeFault(t, err, "CONFLICT")
	create.InputSHA256 = strings.Repeat("f", 64)
	_, err = target.CreateRuntimeTasks(ctx, create)
	assertRuntimeFault(t, err, "CONFLICT")
	mismatch := claimCommand
	mismatch.Labels = []string{"other"}
	assertArchivedClaimFails(t, ctx, target, mismatch, "CONFLICT")
	if _, err := query.Exec(ctx, `ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
		UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE status='doing';
		ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence`); err != nil {
		t.Fatal(err)
	}
	assertArchivedClaimFails(t, ctx, target, claimCommand, "LEASE_LOST")
}

// assertSourceReplay verifies the original payload and reports only a category on failure.
func assertSourceReplay(t *testing.T, category string, actual, original any, err error) {
	t.Helper()
	a, first := json.Marshal(actual)
	b, second := json.Marshal(original)
	if err != nil || first != nil || second != nil || string(a) != string(b) {
		t.Fatalf("%s did not replay its original result: %v", category, err)
	}
}

// assertArchivedClaimFails confirms a replay cannot mint a new lease.
func assertArchivedClaimFails(t *testing.T, ctx context.Context, target *postgres.Schema, command storage.TaskClaimCommand, code string) {
	t.Helper()
	lease, err := target.TaskClaims().Claim(ctx, command)
	if lease != nil {
		t.Fatal("invalid replay returned a lease")
	}
	assertRuntimeFault(t, err, code)
}

// verifyReceiptStageUpgrade reconstructs the previous persisted stage in the isolated database.
func verifyReceiptStageUpgrade(t *testing.T, ctx context.Context, query *pgx.Conn, target *postgres.Schema, image storage.RuntimeArchive,
	operation string, expected storage.CutoverStage) {
	t.Helper()
	_, err := query.Exec(ctx, `ALTER TABLE mantis.command_receipts DISABLE TRIGGER mantis_staged_write_fence;
		TRUNCATE mantis.command_receipts;
		ALTER TABLE mantis.command_receipts ENABLE TRIGGER mantis_staged_write_fence;
		UPDATE mantis.cutover_target_stage SET copied=copied - ARRAY['scylla_claim_receipts','scylla_task_receipts','scylla_writeback_receipts','repository_ref_policy_receipts','repository_link_receipts','rule_sync_command_receipts','credential_lifecycle_receipts','checklist_import_receipts','provisioning_receipts','rule_project_edit_receipts'],
			deferred=deferred || '{"claim-receipts":3,"command-receipts":7,"writeback-receipts":1}'::jsonb WHERE id=1`)
	if err != nil {
		t.Fatal(err)
	}
	old, err := target.CutoverTarget(ctx)
	if err != nil || old.TargetID != expected.TargetID || old.Deferred["command-receipts"] != 7 {
		t.Fatalf("previous receipt stage was not reconstructed: %v", err)
	}
	bad := image
	bad.History.CommandReceipts = append(append([]storage.RuntimeArchiveCommandReceipt(nil), image.History.CommandReceipts...), image.History.CommandReceipts[0])
	if _, err := target.StageScyllaCutover(ctx, operation, bad); err == nil {
		t.Fatal("a later failing batch should roll back the whole receipt extension")
	}
	persisted, err := target.CutoverTarget(ctx)
	if err != nil || !reflect.DeepEqual(old, persisted) {
		t.Fatalf("failed extension rewrote the durable stage: %v", err)
	}
	var count int
	if err := query.QueryRow(ctx, "SELECT count(*) FROM mantis.command_receipts").Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed extension leaked receipt rows: %v", err)
	}
	upgraded, err := target.StageScyllaCutover(ctx, operation, image)
	if err != nil || !reflect.DeepEqual(upgraded, expected) {
		t.Fatalf("the same archive did not extend the existing fenced stage: %v", err)
	}
	repeated, err := target.StageScyllaCutover(ctx, operation, image)
	if err != nil || !reflect.DeepEqual(upgraded, repeated) {
		t.Fatalf("the complete receipt extension did not replay: %v", err)
	}
}

// postgresStageFixture verifies a fresh TLS test database before applying migrations.
func postgresStageFixture(t *testing.T, dsnVariable, instanceID string) (*pgx.Conn, *postgres.Schema) {
	t.Helper()
	return postgresStageFixtureWithOptions(t, dsnVariable, postgres.Options{InstanceID: instanceID})
}

func postgresStageFixtureWithOptions(t *testing.T, dsnVariable string, options postgres.Options) (*pgx.Conn, *postgres.Schema) {
	t.Helper()
	ctx := t.Context()
	dsn := os.Getenv(dsnVariable)
	if dsn == "" {
		t.Fatal("the Scylla archive transfer contract requires an isolated PostgreSQL fixture")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid isolated PostgreSQL fixture configuration")
	}
	query, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		t.Fatal("could not connect to the isolated PostgreSQL fixture")
	}
	t.Cleanup(func() { _ = query.Close(context.Background()) })
	var database string
	var tls, empty bool
	err = query.QueryRow(ctx, `SELECT current_database(),to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&database, &empty, &tls)
	if err != nil || !strings.HasPrefix(database, "mantis_test_") || !tls || !empty {
		t.Fatal("requires an empty mantis_test_* database over TLS")
	}
	target, err := postgres.Open(ctx, dsn, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	if _, err := target.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	return query, target
}
