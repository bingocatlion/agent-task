//go:build scylladb_integration && postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

func TestLiveScyllaPostgresTransfersProtectedKnowledge(t *testing.T) {
	ctx := t.Context()
	_, source, peer := liveRuntimeStores(t)
	_, keys := testGraphStorage(t)
	source.contentKeys, peer.contentKeys = keys, keys
	f := seedArchiveKnowledge(t, source)
	presence := storage.IdentityPresenceCommand{RuntimePresence: storage.RuntimePresence{Machine: "scylla-original", Model: "fixture-model"},
		RequestID: "move-identity-presence"}
	originalPresence, err := source.ReportRuntimeIdentityPresence(ctx, f.key, testAgentBearer, presence)
	if err != nil || originalPresence.RequestID != presence.RequestID {
		t.Fatalf("source presence did not record a receipt: %v", err)
	}
	newerPresence := storage.IdentityPresenceCommand{RuntimePresence: storage.RuntimePresence{Machine: "scylla-latest"}, RequestID: "move-latest-presence"}
	if _, err := peer.ReportRuntimeIdentityPresence(ctx, f.key, testAgentBearer, newerPresence); err != nil {
		t.Fatal(err)
	}
	const rebuildRequest = "move-memory-search-rebuild"
	originalIndex, err := source.RebuildRuntimeMemorySearchWithReceipt(ctx, f.key, testOwnerBearer, rebuildRequest)
	if err != nil || originalIndex.Indexed == 0 {
		t.Fatalf("source rebuild did not create an index receipt: %v", err)
	}
	unpinned := false
	historicalUnpin := storage.MemoryFilePin{MemoryFileRef: f.file, Pinned: &unpinned, RequestID: "move-file-unpin"}
	historicalUnpin.Version = 2
	originalUnpin, err := source.PinRuntimeMemoryFileWithReceipt(ctx, f.key, testOwnerBearer, historicalUnpin)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.PinRuntimeMemoryFile(ctx, f.key, testOwnerBearer, historicalUnpin.MemoryFileRef, true); err != nil {
		t.Fatal(err)
	}
	fileCleanup := storage.MemoryFileRetentionInput{Project: f.key.Project, FileKeepVersions: 50, FileMaxAgeHours: 1,
		Limit: 1, Apply: true, RequestID: "move-file-cleanup"}
	originalCleanup, err := source.RetainRuntimeMemoryFiles(ctx, f.key, testOwnerBearer, fileCleanup)
	if err != nil || originalCleanup.FileVersions != 0 {
		t.Fatalf("source file cleanup fixture must save an empty result: %+v (%v)", originalCleanup, err)
	}
	provisioned := storage.ProjectKey{Tenant: f.key.Tenant, Project: "provisioned-at-source"}
	provision := storage.ProjectCreationCommand{
		Project: storage.RuntimeProject{ID: provisioned.Project, UnblockOn: "review"}, RequestID: "move-project-receipt",
	}
	originalProject, err := source.CreateRuntimeProjectWithReceipt(ctx, provisioned, testOwnerBearer, provision)
	if err != nil {
		t.Fatal(err)
	}
	unusedInvite := storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{
		ProjectKey: provisioned, OwnerCredential: testOwnerBearer, Scope: "read", Code: "fixture-scylla-unused-enrollment-code",
	}, RequestID: "move-unused-enrollment"}
	originalInvite, err := source.CreateRuntimeEnrollmentWithReceipt(ctx, unusedInvite)
	if err != nil {
		t.Fatal(err)
	}
	usedInvite := unusedInvite
	usedInvite.Code, usedInvite.RequestID = "fixture-scylla-used-direct-enrollment-code", "move-used-enrollment"
	if _, err := source.CreateRuntimeEnrollmentWithReceipt(ctx, usedInvite); err != nil {
		t.Fatal(err)
	}
	direct := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
		Tenant: f.key.Tenant, Code: usedInvite.Code, ID: "direct-enrollee", Name: "Direct enrollee", Proof: strings.Repeat("a1", 32),
		Credential: "fixture-scylla-original-enrollment-credential",
	}, RequestID: "move-direct-enrollment-receipt"}
	originalEnrollment, err := source.EnrollRuntimeAgentWithReceipt(ctx, direct)
	if err != nil || originalEnrollment.Token == "" {
		t.Fatalf("source enrollment failed: %v", err)
	}
	approvalInvite := unusedInvite
	approvalInvite.Code, approvalInvite.RequestID, approvalInvite.Approval = "fixture-scylla-approval-enrollment-code", "move-approval-invitation", true
	if _, err := source.CreateRuntimeEnrollmentWithReceipt(ctx, approvalInvite); err != nil {
		t.Fatal(err)
	}
	application := storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
		Tenant: f.key.Tenant, Code: approvalInvite.Code, ID: "approved-enrollee", Name: "Approved enrollee", Proof: strings.Repeat("b2", 32),
	}, RequestID: "move-registration-submission"}
	originalApplication, err := peer.BeginRuntimeRegistration(ctx, application)
	if err != nil {
		t.Fatal(err)
	}
	approvalDecision := storage.RegistrationDecisionCommand{ID: originalApplication.ID, State: "approved", RequestID: "move-registration-decision"}
	originalDecision, err := source.DecideRuntimeRegistration(ctx, provisioned, testOwnerBearer, approvalDecision)
	if err != nil {
		t.Fatal(err)
	}
	claim := storage.RuntimeRegistrationClaim{Tenant: f.key.Tenant, ID: originalApplication.ID, Proof: application.Proof,
		Credential: "fixture-scylla-approved-enrollment-credential", RequestID: "move-registration-claim"}
	originalClaim, err := peer.ClaimRuntimeRegistration(ctx, claim)
	if err != nil || originalClaim.Token == "" {
		t.Fatalf("source claim failed: %v", err)
	}
	pendingInvite := approvalInvite
	pendingInvite.Code, pendingInvite.RequestID = "fixture-scylla-pending-registration-code", ""
	if _, err := source.CreateRuntimeEnrollmentWithReceipt(ctx, pendingInvite); err != nil {
		t.Fatal(err)
	}
	pending := application
	pending.ID, pending.Code, pending.RequestID = "pending-enrollee", pendingInvite.Code, ""
	if _, err := peer.BeginRuntimeRegistration(ctx, pending); err != nil {
		t.Fatal(err)
	}
	legacyWrite := storage.RuleInput{Slug: "transferred-literal-rule", Body: "Treat {{value}} literally.", RequestID: "move-literal-publish"}
	originalLegacy, err := source.PublishRuntimeLegacyRule(ctx, f.key.Tenant, testOwnerBearer, legacyWrite)
	if err != nil {
		t.Fatal(err)
	}
	legacyPin := storage.RuleBinding{Project: provisioned.Project, Slug: originalLegacy.Slug, Version: &originalLegacy.Version, RequestID: "move-literal-pin"}
	originalLegacyPin, err := source.BindRuntimeLegacyRule(ctx, provisioned, testOwnerBearer, legacyPin)
	if err != nil {
		t.Fatal(err)
	}
	newerLegacy, err := source.PublishRuntimeLegacyRule(ctx, f.key.Tenant, testOwnerBearer,
		storage.RuleInput{Slug: originalLegacy.Slug, Body: "Current literal rule."})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.BindRuntimeLegacyRule(ctx, provisioned, testOwnerBearer,
		storage.RuleBinding{Project: provisioned.Project, Slug: originalLegacy.Slug}); err != nil {
		t.Fatal(err)
	}
	const editRuleSet = "project-edit-rules"
	const defaults = `{"suite":"scylla"}`
	createRules := storage.RuleSetInput{Slug: editRuleSet, Name: "Project edit rules", RequestID: "catalog-edit-create",
		DefaultVars: map[string]any{"suite": "scylla"}}
	originalSet, err := source.CreateRuntimeRuleSet(ctx, f.key.Tenant, testOwnerBearer, createRules, defaults)
	if err != nil {
		t.Fatal(err)
	}
	zero := 0
	if _, err := source.WriteRuntimeRuleFile(ctx, f.key.Tenant, testOwnerBearer, storage.RuleFileInput{
		RuleSet: editRuleSet, LogicalPath: "AGENTS.md", Target: "all", MergeMode: "replace",
		Body: "Verify rules after transfer.", ExpectedVersion: &zero,
	}, "[]", false); err != nil {
		t.Fatal(err)
	}
	if _, err := source.ReleaseRuntimeRuleSet(ctx, f.key.Tenant, testOwnerBearer, storage.RuleSetReleaseInput{
		RuleSet: editRuleSet, RequestID: "project-edit-release", ExpectedRelease: &zero,
	}, "{}", strings.Repeat("e", 64)); err != nil {
		t.Fatal(err)
	}
	editBinding := storage.RuleSetBinding{Project: provisioned.Project, RuleSet: editRuleSet, Priority: 3, RequestID: "project-edit-bind",
		Expected: &storage.RuleSetBindingExpectation{}}
	originalBinding, err := source.SetRuntimeRuleBinding(ctx, f.key.Tenant, testOwnerBearer, editBinding, false)
	if err != nil {
		t.Fatal(err)
	}
	editVars := storage.ProjectRuleVariablesInput{Project: provisioned.Project, Name: "Original project variables",
		ExpectedRevision: &zero, RequestID: "project-edit-variables"}
	const rawVars = `{"suite":"scylla"}`
	originalVars, err := source.WriteRuntimeRuleVariables(ctx, provisioned, testOwnerBearer, editVars, rawVars)
	if err != nil {
		t.Fatal(err)
	}
	const ruleEditor, editorBearer = "cutover-rule-editor", "fixture-bearer-for-cutover-rule-editor"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: provisioned, ID: ruleEditor,
		OwnerCredential: testOwnerBearer, Credential: editorBearer, Name: "Rule override editor", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	enabled, initialGrantVersion := true, int64(0)
	ruleGrant := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: provisioned.Project, AgentID: ruleEditor},
		Resource: storage.ProjectRuleResource, ResourceID: provisioned.Project, Action: storage.EditRuleOverride,
		Channel: storage.CredentialChannelMCP, Enabled: &enabled, ExpectedVersion: &initialGrantVersion, RequestID: "move-rule-grant"}
	originalGrant, err := source.WriteRuntimeRuleGrant(ctx, f.key.Tenant, testOwnerBearer, ruleGrant)
	if err != nil {
		t.Fatal(err)
	}
	mcpContext := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	draftGrant := ruleGrant
	draftGrant.Resource, draftGrant.ResourceID, draftGrant.Action, draftGrant.RequestID =
		storage.RuleSetResource, editRuleSet, storage.EditRuleDraft, ""
	if _, err := source.WriteRuntimeRuleGrant(ctx, f.key.Tenant, testOwnerBearer, draftGrant); err != nil {
		t.Fatal(err)
	}
	draftEdit := storage.RuleFileInput{RuleSet: editRuleSet, LogicalPath: "delegated.md", Target: "all", MergeMode: "append",
		Body: "Recover this delegated revision.", ExpectedVersion: &zero, RequestID: "catalog-delegated-draft"}
	originalDraft, err := source.WriteRuntimeRuleFile(mcpContext, f.key.Tenant, editorBearer, draftEdit, "[]", false)
	if err != nil {
		t.Fatal(err)
	}
	override := storage.RuleOverrideInput{Project: provisioned.Project, LogicalPath: "overrides/receipt.md", Target: "all", MergeMode: "replace",
		Body: "Original delegated override.", ExpectedVersion: &zero, RequestID: "move-delegated-override"}
	originalOverride, err := source.WriteRuntimeRuleOverride(mcpContext, provisioned, editorBearer, override, false)
	if err != nil {
		t.Fatal(err)
	}
	currentOverride := override
	currentOverride.Body, currentOverride.ExpectedVersion, currentOverride.RequestID = "Current Owner override.", &originalOverride.Version, ""
	if _, err := source.WriteRuntimeRuleOverride(ctx, provisioned, testOwnerBearer, currentOverride, false); err != nil {
		t.Fatal(err)
	}
	const disabledAgent = "revoked-before-cutover"
	const retiredBearer = "fixture-bearer-revoked-before-cutover"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: provisioned, ID: disabledAgent,
		OwnerCredential: testOwnerBearer, Credential: retiredBearer, Name: "Disabled before cutover", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	deactivation := storage.RuntimeAgentDeactivation{Tenant: f.key.Tenant, AgentID: disabledAgent,
		OwnerCredential: testOwnerBearer, RequestID: "move-agent-deactivation"}
	if err := source.DeactivateRuntimeAgent(ctx, deactivation); err != nil {
		t.Fatal(err)
	}
	replacement, err := source.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: f.key.Tenant, AgentID: disabledAgent,
		OwnerCredential: testOwnerBearer, NewCredential: "fixture-bearer-after-agent-reactivation", Lifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	credential := storage.RuntimeCredentialChange{Tenant: f.key.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-revoked-before-knowledge-cutover", RequestID: "credential-before-knowledge-cutover",
		Channel: storage.CredentialChannelBoth, Lifetime: time.Hour, Label: "Revoked before cutover"}
	issued, err := source.IssueRuntimeCredential(ctx, credential)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.ReportRuntimeIdentity(ctx, f.key.Tenant, issued.Token, storage.RuntimePresence{}); err != nil {
		t.Fatal(err)
	}
	credential.TokenID = issued.TokenID
	if err := peer.RevokeRuntimeCredential(ctx, credential); err != nil {
		t.Fatal(err)
	}
	original, err := source.ListRuntimeCredentials(ctx, credential, 0)
	if err != nil || len(original) == 0 || original[0].Revoked == nil {
		t.Fatalf("source credential revocation not visible: %v", err)
	}
	if len(original) != 2 || original[0].LastUsed == nil || original[1].LastUsed != nil {
		t.Fatal("source did not isolate activity to the credential used for identity reporting")
	}
	const lifecycleAgent, enrolled = "cutover-primary-agent", "fixture-primary-before-rotation"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: f.key, ID: lifecycleAgent,
		OwnerCredential: testOwnerBearer, Credential: enrolled, Name: "Lifecycle Worker", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	rotate := storage.RuntimeCredentialChange{Tenant: f.key.Tenant, AgentID: lifecycleAgent, OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-primary-rotated-at-source", RequestID: "move-primary-rotation", Lifetime: time.Hour, Grace: 10 * time.Minute}
	rotated, err := source.RotateRuntimeAgent(ctx, rotate)
	if err != nil {
		t.Fatal(err)
	}
	renew := storage.RuntimeCredentialChange{Tenant: f.key.Tenant, AgentID: lifecycleAgent, OwnerCredential: testOwnerBearer,
		RequestID: "move-primary-renewal", Lifetime: 2 * time.Hour}
	renewed, err := peer.RenewRuntimeAgent(ctx, renew)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := source.IssueRuntimeCredential(ctx, storage.RuntimeCredentialChange{Tenant: f.key.Tenant, AgentID: lifecycleAgent,
		OwnerCredential: testOwnerBearer, NewCredential: "fixture-sibling-after-rotation", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	legacyGrant, legacyRef := seedLegacySecondaryGrant(t, source, f.neighbor, lifecycleAgent)
	query, target := postgresStageFixtureWithOptions(t, "MANTIS_POSTGRES_SCYLLA_KNOWLEDGE_TEST_DSN", postgres.Options{
		InstanceID: "scylla-knowledge-cutover", ContentKeyFile: archiveTargetContentKey(t),
	})
	fence, err := source.BeginTenantWriteFreeze(ctx, f.key.Tenant, "move-knowledge")
	if err != nil {
		t.Fatal(err)
	}
	if report, err := peer.ReportRuntimeIdentity(ctx, f.key.Tenant, sibling.Token, storage.RuntimePresence{}); err != nil || report.Actor.ID != lifecycleAgent {
		t.Fatalf("frozen source rejected read-only identity: %v", err)
	}
	if _, err := peer.ReportRuntimeIdentity(ctx, f.key.Tenant, sibling.Token, storage.RuntimePresence{Machine: "fixture"}); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("frozen source accepted a presence mutation: %v", err)
	}
	archive, err := peer.ExportFrozenTenantArchive(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	noKeys, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.StageScyllaCutover(ctx, fence.ID, noKeys); err == nil {
		t.Fatal("PostgreSQL staged an archive before the source knowledge was authenticated")
	}
	image, err := ProjectRuntimeArchiveWithContentKeys(ctx, archive, keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := query.Exec(ctx, `CREATE FUNCTION mantis.fixture_reject_knowledge() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'fixture rejected memory after document staging'; END $$;
		CREATE TRIGGER fixture_reject_knowledge BEFORE INSERT ON mantis.memory_entries
		FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_knowledge()`); err != nil {
		t.Fatal(err)
	}
	if _, err := target.StageScyllaCutover(ctx, fence.ID, image); err == nil {
		t.Fatal("target ignored the injected memory failure")
	}
	var partial bool
	if err := query.QueryRow(ctx, `SELECT EXISTS(SELECT FROM mantis.tenants)
		OR EXISTS(SELECT FROM mantis.plan_documents) OR EXISTS(SELECT FROM mantis.cutover_target_stage)`).Scan(&partial); err != nil || partial {
		t.Fatalf("a failed batch left staged knowledge or authority: partial=%v error=%v", partial, err)
	}
	if _, err := query.Exec(ctx, `DROP TRIGGER fixture_reject_knowledge ON mantis.memory_entries;
		DROP FUNCTION mantis.fixture_reject_knowledge()`); err != nil {
		t.Fatal(err)
	}
	stage, err := target.StageScyllaCutover(ctx, fence.ID, image)
	if err != nil || stage.Phase != "staged" || len(stage.Deferred) != 0 {
		t.Fatalf("stage protected knowledge: %v", err)
	}
	for table, expected := range map[string]int64{
		"plan_documents": 2, "memory_entries": 9, "memory_tombstones": 1, "memory_file_pins": 1,
		"memory_file_conflicts": 2, "scylla_knowledge_receipts": 12, "agent_token_activity": 1, "provisioning_receipts": 4,
		"agent_enrollments": 4, "agent_registrations": 2, "scylla_registration_receipts": 4,
		"rule_project_edit_receipts": 5, "rule_catalog_receipts": 2, "legacy_rule_publish_receipts": 1, "identity_presence_receipts": 2,
	} {
		if got := stage.Copied[table]; got != expected {
			t.Fatalf("staged %s = %d, want %d", table, got, expected)
		}
	}
	replayed, err := target.StageScyllaCutover(ctx, fence.ID, image)
	assertSourceReplay(t, "stage replay", replayed, stage, err)
	var payload, memo, candidate []byte
	if err := query.QueryRow(ctx, `SELECT
		(SELECT content FROM mantis.plan_documents WHERE version=1),
		(SELECT body FROM mantis.memory_entries WHERE memory_key='reference' AND version=1),
		(SELECT incoming_body FROM mantis.memory_file_conflicts WHERE id=$1)`, f.pending.ConflictID).Scan(&payload, &memo, &candidate); err != nil {
		t.Fatal(err)
	}
	for _, body := range [][]byte{payload, memo, candidate} {
		id, err := storage.ContentEnvelopeKeyID(body)
		if err != nil || id != "target" || bytes.Contains(body, []byte("knowledge")) ||
			bytes.Contains(body, f.document.Content) || bytes.Contains(body, []byte(f.offline.Body)) {
			t.Fatalf("destination did not reseal the revision: key=%q error=%v", id, err)
		}
	}
	coordinates, err := target.SealableScyllaCutover(ctx, f.key.Tenant, fence.ID, stage.TargetID, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := peer.SealTenantCutover(ctx, fence, coordinates)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.ActivateScyllaCutover(ctx, proof, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	gotPresence, err := target.ReportRuntimeIdentityPresence(ctx, f.key, testAgentBearer, presence)
	assertSourceReplay(t, "presence metadata", gotPresence, originalPresence, err)
	var latestMachine string
	if err := query.QueryRow(ctx, `SELECT machine FROM mantis.agent_presence WHERE tenant_id=$1 AND agent_id='agent'`, f.key.Tenant).
		Scan(&latestMachine); err != nil || latestMachine != newerPresence.Machine {
		t.Fatalf("presence replay changed the migrated metadata: %q (%v)", latestMachine, err)
	}
	t.Log("ScyllaDB preserved the original presence receipt and the latest machine after PostgreSQL activation")
	gotProject, err := target.CreateRuntimeProjectWithReceipt(ctx, provisioned, testOwnerBearer, provision)
	assertSourceReplay(t, "project creation", gotProject, originalProject, err)
	unusedInvite.Code = "fixture-new-code-must-not-replace-migrated-invitation"
	replayedInvite, err := target.CreateRuntimeEnrollmentWithReceipt(ctx, unusedInvite)
	assertSourceReplay(t, "unused invitation", replayedInvite, originalInvite, err)
	_, err = target.CreateRuntimeEnrollmentWithReceipt(ctx, usedInvite)
	assertRuntimeFault(t, err, "CONFLICT")
	direct.ID, direct.Credential = "new-generated-id", "fixture-new-generated-credential-on-retry"
	gotEnrollment, err := target.EnrollRuntimeAgentWithReceipt(ctx, direct)
	assertSourceReplay(t, "direct enrollment", gotEnrollment, originalEnrollment, err)
	direct.Proof = strings.Repeat("b2", 32)
	_, err = target.EnrollRuntimeAgentWithReceipt(ctx, direct)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	t.Log("ScyllaDB invitation and direct enrollment receipts survived frozen migration and activated PostgreSQL replay")
	application.ID = "replacement-reservation"
	gotApplication, err := target.BeginRuntimeRegistration(ctx, application)
	assertSourceReplay(t, "approval submission", gotApplication, originalApplication, err)
	gotDecision, err := target.DecideRuntimeRegistration(ctx, provisioned, testOwnerBearer, approvalDecision)
	assertSourceReplay(t, "approval decision", gotDecision, originalDecision, err)
	claim.Credential = "fixture-new-generated-credential-on-claim-retry"
	gotClaim, err := target.ClaimRuntimeRegistration(ctx, claim)
	assertSourceReplay(t, "approval claim", gotClaim, originalClaim, err)
	claim.Proof = strings.Repeat("c3", 32)
	_, err = target.ClaimRuntimeRegistration(ctx, claim)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	registered, err := target.ListRuntimeRegistrations(ctx, provisioned, testOwnerBearer)
	if err != nil || len(registered) != 2 || registered[0].ID != pending.ID || registered[0].State != "pending" ||
		registered[1].ID != originalApplication.ID || registered[1].State != "claimed" {
		t.Fatalf("PostgreSQL did not preserve the pending and claimed applications: %v", err)
	}
	pendingClaim := storage.RuntimeRegistrationClaim{Tenant: f.key.Tenant, ID: pending.ID, Proof: pending.Proof,
		Credential: "fixture-scylla-pending-enrollee-credential", RequestID: "claim-after-activation"}
	_, err = target.ClaimRuntimeRegistration(ctx, pendingClaim)
	assertRuntimeFault(t, err, "CONFLICT")
	if _, err := target.DecideRuntimeRegistration(ctx, provisioned, testOwnerBearer,
		storage.RegistrationDecisionCommand{ID: pending.ID, State: "approved", RequestID: "approve-after-activation"}); err != nil {
		t.Fatal(err)
	}
	activated, err := target.ClaimRuntimeRegistration(ctx, pendingClaim)
	if err != nil || activated.Actor.ID != pending.ID || activated.Token == "" {
		t.Fatalf("PostgreSQL could not finish the pending source application: %v", err)
	}
	t.Log("ScyllaDB approval submission, decision and claim receipts survived PostgreSQL activation")
	gotLegacy, err := target.PublishRuntimeLegacyRule(ctx, f.key.Tenant, testOwnerBearer, legacyWrite)
	assertSourceReplay(t, "legacy publication", gotLegacy, originalLegacy, err)
	gotPin, err := target.BindRuntimeLegacyRule(ctx, provisioned, testOwnerBearer, legacyPin)
	assertSourceReplay(t, "legacy pin", gotPin, originalLegacyPin, err)
	selectedRules, err := target.ReadRuntimeRuleReferences(ctx, provisioned, testOwnerBearer)
	if err != nil || len(selectedRules) == 0 || selectedRules[0].Slug != originalLegacy.Slug || selectedRules[0].Version != newerLegacy.Version {
		t.Fatalf("legacy pin replay changed the current rule selection: %+v (%v)", selectedRules, err)
	}
	gotBinding, err := target.SetRuntimeRuleBinding(ctx, f.key.Tenant, testOwnerBearer, editBinding, false)
	assertSourceReplay(t, "project rule binding", gotBinding, originalBinding, err)
	gotVars, err := target.WriteRuntimeRuleVariables(ctx, provisioned, testOwnerBearer, editVars, rawVars)
	assertSourceReplay(t, "project rule variables", gotVars, originalVars, err)
	gotRuleGrant, err := target.WriteRuntimeRuleGrant(ctx, f.key.Tenant, testOwnerBearer, ruleGrant)
	assertSourceReplay(t, "rule grant", gotRuleGrant, originalGrant, err)
	gotSet, err := target.CreateRuntimeRuleSet(ctx, f.key.Tenant, testOwnerBearer, createRules, defaults)
	assertSourceReplay(t, "rule set creation", gotSet, originalSet, err)
	gotDraft, err := target.WriteRuntimeRuleFile(mcpContext, f.key.Tenant, editorBearer, draftEdit, "[]", false)
	assertSourceReplay(t, "delegated draft", gotDraft, originalDraft, err)
	gotOverride, err := target.WriteRuntimeRuleOverride(mcpContext, provisioned, editorBearer, override, false)
	assertSourceReplay(t, "delegated rule override", gotOverride, originalOverride, err)
	gotOverride, err = target.ReadRuntimeRuleOverride(mcpContext, provisioned, editorBearer,
		storage.RuleOverrideQuery{Project: provisioned.Project, LogicalPath: override.LogicalPath, Target: override.Target})
	if err != nil || gotOverride.Version != 2 || gotOverride.Body != currentOverride.Body {
		t.Fatalf("historical delegated override replaced the current rule: %+v (%v)", gotOverride, err)
	}
	changed := provision
	changed.Project.UnblockOn = "done"
	_, err = target.CreateRuntimeProjectWithReceipt(ctx, provisioned, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	if err := target.DeactivateRuntimeAgent(ctx, deactivation); err != nil {
		t.Fatal(err)
	}
	if _, err := target.AuthenticateRuntime(ctx, f.key.Tenant, replacement.Token); err != nil {
		t.Fatalf("archived deactivation affected the replacement credential: %v", err)
	}
	_, err = target.AuthenticateRuntime(ctx, f.key.Tenant, retiredBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	events, err := target.ReadRuntimeProjectEvents(ctx, provisioned, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, item := range events.Items {
		counts[item.Kind]++
	}
	if counts["project_created"] != 1 || counts["agent_revoked"] != 1 {
		t.Fatalf("target did not retain exactly one event per command: %v", counts)
	}
	if err := source.EndTenantWriteFreeze(ctx, fence); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("original freeze could release the sealed source: %v", err)
	}
	verifyMigratedSecondaryGrant(t, target, legacyGrant, legacyRef)
	migrated, err := target.ListRuntimeCredentials(ctx, credential, 0)
	if err != nil || len(migrated) == 0 || migrated[0].TokenID != issued.TokenID || migrated[0].Revoked == nil ||
		!migrated[0].Revoked.Equal(*original[0].Revoked) || !migrated[0].Expires.Equal(issued.Expires) || migrated[0].State != "revoked" {
		t.Fatalf("target credentials did not preserve the exact revocation time: %+v, %v", migrated, err)
	}
	if len(migrated) != 2 || migrated[0].LastUsed == nil || !migrated[0].LastUsed.Equal(*original[0].LastUsed) || migrated[1].LastUsed != nil {
		t.Fatal("target did not preserve the exact per-credential activity timestamp")
	}
	_, err = target.AuthenticateRuntime(ctx, f.key.Tenant, issued.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	_, err = target.IssueRuntimeCredential(ctx, credential)
	assertRuntimeFault(t, err, "CONFLICT")
	rotate.NewCredential = "fixture-retry-must-return-source-primary"
	rotationReplay, err := target.RotateRuntimeAgent(ctx, rotate)
	if err != nil || rotationReplay.TokenID != rotated.TokenID || rotationReplay.Token != rotated.Token ||
		rotationReplay.PreviousExpiresAt == nil || !rotationReplay.PreviousExpiresAt.Equal(*rotated.PreviousExpiresAt) {
		t.Fatalf("target did not replay the source rotation or preserve predecessor grace: %v", err)
	}
	renewalReplay, err := target.RenewRuntimeAgent(ctx, renew)
	if err != nil || renewalReplay.TokenID != renewed.TokenID || !renewalReplay.Expires.Equal(renewed.Expires) {
		t.Fatalf("target did not replay the source renewal: %v", err)
	}
	for _, bearer := range []string{enrolled, rotated.Token, sibling.Token} {
		if actor, err := target.AuthenticateRuntime(ctx, f.key.Tenant, bearer); err != nil || actor.ID != lifecycleAgent {
			t.Fatalf("target did not preserve an active primary, grace predecessor or sibling: %v", err)
		}
	}
	renew.RequestID, renew.Lifetime = "renew-after-activation", 3*time.Hour
	newRenewal, err := target.RenewRuntimeAgent(ctx, renew)
	if err != nil || newRenewal.TokenID != rotated.TokenID || !newRenewal.Expires.After(renewed.Expires) {
		t.Fatalf("target did not renew the migrated primary ahead of its newer independent sibling: %v", err)
	}

	doc, err := target.ReadRuntimePlanDocument(ctx, f.key, f.observer, f.document.DocumentRef)
	if err != nil || doc.Version != 2 || string(doc.Content) != "Current task instructions" {
		t.Fatalf("target document head = %+v, %v", doc.DocumentMeta, err)
	}
	first := f.document.DocumentRef
	first.Version = 1
	doc, err = target.ReadRuntimePlanDocument(ctx, f.key, f.observer, first)
	if err != nil || !bytes.Equal(doc.Content, f.document.Content) {
		t.Fatalf("target old document version = %+v, %v", doc.DocumentMeta, err)
	}
	receipt, err := target.PutRuntimeDocument(ctx, f.key, testOwnerBearer, f.document)
	assertSourceReplay(t, "document revision receipt", receipt, f.documentMeta, err)
	private := storage.MemoryRef{Project: f.key.Project, Scope: "agent", Owner: "agent", Key: "private"}
	if row, err := target.ReadRuntimeMemory(ctx, f.key, testAgentBearer, private); err != nil || row.Body != "Protected knowledge scope" {
		t.Fatalf("target private memory = %+v, %v", row, err)
	}
	_, err = target.ReadRuntimeMemory(ctx, f.key, f.observer, private)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = target.ReadRuntimeMemory(ctx, f.neighbor, f.observer, storage.MemoryRef{
		Project: f.neighbor.Project, Scope: f.memory.Scope, Key: f.memory.Key,
	})
	assertRuntimeFault(t, err, "FORBIDDEN")
	var matches []storage.RuntimeMemoryRecord
	err = target.WalkRuntimeMemoryCatalog(ctx, f.key, f.observer, storage.MemoryCatalogFilter{SearchText: "Searchable project", Limit: 10},
		func(row storage.RuntimeMemoryRecord) (bool, error) { matches = append(matches, row); return true, nil })
	if err != nil || len(matches) != 1 || matches[0].Key != "reference" || matches[0].Version != 2 {
		t.Fatalf("rebuilt search did not find only the current memory = %+v, %v", matches, err)
	}
	revision, err := target.PutRuntimeMemory(ctx, f.key, testAgentBearer, f.memory)
	if err != nil || revision.Version != 1 || revision.Body != f.memory.Body {
		t.Fatalf("memory replay did not recover the original version = %+v, %v", revision, err)
	}
	deleted, err := target.DeleteRuntimeMemory(ctx, f.key, testOwnerBearer, f.deletion)
	assertSourceReplay(t, "memory deletion receipt", deleted, f.deleted, err)
	head, err := target.ReadRuntimeMemoryFileHead(ctx, f.key, testOwnerBearer, f.removed)
	if err != nil || head.Version != 1 || !head.Deleted {
		t.Fatalf("tombstone was lost after transfer = %+v, %v", head, err)
	}
	pruned := f.file
	pruned.Version = 1
	_, err = target.ReadRuntimeMemory(ctx, f.key, testOwnerBearer, pruned.Address())
	assertRuntimeFault(t, err, "NOT_FOUND")
	conflict, err := target.ReadRuntimeMemoryFileConflict(ctx, f.key, testOwnerBearer, f.pending.ConflictID)
	if err != nil || conflict.BaseVersion != 1 || conflict.Base != nil || conflict.Observed == nil || conflict.Observed.Version != 4 ||
		conflict.Current == nil || conflict.Current.Version != 5 || conflict.Incoming != f.offline.Body {
		t.Fatalf("pending candidate lost its coordinates = %+v, %v", conflict, err)
	}
	sync, err := target.SyncRuntimeMemoryFile(ctx, f.key, testOwnerBearer, f.offline)
	assertSourceReplay(t, "file sync receipt", sync, f.pending, err)
	decision, err := target.ResolveRuntimeMemoryFileConflict(ctx, f.key, testOwnerBearer, f.decision)
	assertSourceReplay(t, "file review receipt", decision, f.resolved, err)
	followup, err := target.ResolveRuntimeMemoryFileConflict(ctx, f.key, testOwnerBearer, storage.RuntimeMemoryFileResolution{
		ConflictID: f.pending.ConflictID, ExpectedVersion: 5, Resolution: "incoming", RequestID: "review-after-cutover",
		Fingerprint: f.decision.Fingerprint,
	})
	if err != nil || followup.Head.Version != 6 {
		t.Fatalf("target could not review the original pending candidate: %+v, %v", followup, err)
	}
	if row, err := target.ReadRuntimeMemory(ctx, f.key, testOwnerBearer, f.file.Address()); err != nil || row.Body != f.offline.Body {
		t.Fatalf("the reviewed candidate was not published on the target: %+v, %v", row, err)
	}
	retention, err := target.RetainRuntimeKnowledge(ctx, f.key, testOwnerBearer, f.retention)
	if err != nil || retention != (storage.RuntimeKnowledgeRetentionResult{}) {
		t.Fatalf("retention receipt = %+v, %v", retention, err)
	}
	diff := f.retention
	diff.BlobMinAgeHours++
	_, err = target.RetainRuntimeKnowledge(ctx, f.key, testOwnerBearer, diff)
	assertRuntimeFault(t, err, "CONFLICT")
	replayedUnpin, err := target.PinRuntimeMemoryFileWithReceipt(ctx, f.key, testOwnerBearer, historicalUnpin)
	assertSourceReplay(t, "historical file unpin", replayedUnpin, originalUnpin, err)
	changedPin := historicalUnpin
	pinned := true
	changedPin.Pinned = &pinned
	_, err = target.PinRuntimeMemoryFileWithReceipt(ctx, f.key, testOwnerBearer, changedPin)
	assertRuntimeFault(t, err, "CONFLICT")
	recoveredIndex, err := target.RebuildRuntimeMemorySearchWithReceipt(ctx, f.key, testOwnerBearer, rebuildRequest)
	assertSourceReplay(t, "memory search rebuild", recoveredIndex, originalIndex, err)
	freshIndex, err := target.RebuildRuntimeMemorySearchWithReceipt(ctx, f.key, testOwnerBearer, "rebuild-search-after-activation")
	if err != nil || freshIndex.Generation <= originalIndex.Generation {
		t.Fatalf("fresh rebuild did not observe the activated project: %v", err)
	}
	t.Log("ScyllaDB memory search rebuild receipt survived PostgreSQL activation")
	replayedCleanup, err := target.RetainRuntimeMemoryFiles(ctx, f.key, testOwnerBearer, fileCleanup)
	assertSourceReplay(t, "original file-only cleanup", replayedCleanup, originalCleanup, err)
	fileCleanup.Limit++
	_, err = target.RetainRuntimeMemoryFiles(ctx, f.key, testOwnerBearer, fileCleanup)
	assertRuntimeFault(t, err, "CONFLICT")
	var pins, receipts int
	if err := query.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.memory_file_pins WHERE version=2),
		(SELECT count(*) FROM mantis.command_receipts WHERE kind='knowledge-retention' AND request_id=$1)`, f.retention.RequestID).Scan(&pins, &receipts); err != nil {
		t.Fatal(err)
	}
	if pins != 1 || receipts != 1 {
		t.Fatalf("file pin or command receipt was lost: pins=%d receipts=%d", pins, receipts)
	}
	t.Log("Re-sealed source revisions and candidate under the target key, activated the target and replayed all original knowledge commands")
}

// seedLegacySecondaryGrant models an archived project grant revoked by an older Hub.
func seedLegacySecondaryGrant(t *testing.T, source *TenantStore, key storage.ProjectKey, agent string) (storage.RuntimeCredentialChange, storage.RuntimeRepositoryRef) {
	t.Helper()
	ctx := t.Context()
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: agent, OwnerCredential: testOwnerBearer,
		Channel: storage.CredentialChannelBoth, Lifetime: time.Hour, NewCredential: "fixture-legacy-secondary-before-cutover"}
	if _, err := source.PutRuntimeProjectGrant(ctx, in, storage.AgentProjectGrant{Enabled: true, Scope: "read"}, 0); err != nil {
		t.Fatal(err)
	}
	ref := linkTestRepository(t, source, key)
	branch := storage.RepositoryBranch{Name: "feature/legacy", Commit: strings.Repeat("e", 40)}
	if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{agent: {branch.Name}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.IssueRuntimeCredential(ctx, in); err != nil {
		t.Fatal(err)
	}
	stageLegacyProjectRevocation(t, source, in)
	return in, ref
}

// verifyMigratedSecondaryGrant checks that restoring project membership cannot restore old branch access.
func verifyMigratedSecondaryGrant(t *testing.T, target *postgres.Schema, in storage.RuntimeCredentialChange, ref storage.RuntimeRepositoryRef) {
	t.Helper()
	ctx := t.Context()
	original := in.NewCredential
	items, err := target.ListRuntimeProjectGrants(ctx, in)
	if err != nil || len(items) != 2 || !items[0].Primary || items[1].Project != in.Project || items[1].Enabled || items[1].Version != 2 {
		t.Fatalf("target did not preserve the disabled grant and its version: %+v, %v", items, err)
	}
	_, err = target.AuthenticateRuntime(ctx, in.Tenant, original)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	current, err := target.PutRuntimeProjectGrant(ctx, in, storage.AgentProjectGrant{Enabled: true, Scope: "read"}, 2)
	if err != nil || current.Version != 3 || !current.Enabled {
		t.Fatalf("could not restore the archived project grant: %+v, %v", current, err)
	}
	in.NewCredential = "fixture-fresh-secondary-after-cutover"
	fresh, err := target.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := target.ReadRuntimeBranchInventory(ctx, ref, fresh.Token)
	if err != nil || inventory.Version != 1 || len(inventory.Branches) != 0 || inventory.DefaultBranch != "" {
		t.Fatalf("restoring the migrated grant restored its archived branch access: version=%d, branches=%d, default=%q, err=%v",
			inventory.Version, len(inventory.Branches), inventory.DefaultBranch, err)
	}
	policy, err := target.ReadRuntimeRefPolicy(ctx, ref, testOwnerBearer)
	if err != nil || policy.Version != 2 || policy.Mode != "restricted" || len(policy.Grants) != 0 {
		t.Fatalf("archived ref grant was not retired and versioned: %+v, %v", policy, err)
	}
	_, err = target.AuthenticateRuntime(ctx, in.Tenant, original)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
}
