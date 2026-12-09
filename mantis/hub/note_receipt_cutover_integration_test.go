//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/base64"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
	"mantis.local/mantis/hub/storage/sqlite"
)

type cutoverTerminalRunner struct {
	ref      RunnerDispatchRef
	observed DispatchUpdate
	original Dispatch
	worker   string
}

func seedSQLiteTerminalCutover(t *testing.T, store *Store, owner Actor, ownerToken string, legacy bool) cutoverTerminalRunner {
	t.Helper()
	ctx := t.Context()
	project := "runner-cutover"
	reserve := store.ReserveKeyedDispatch
	if legacy {
		project = "legacy-runner-cutover"
		reserve = store.ReserveDispatch
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	task, err := store.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "create-sqlite-terminal-task",
		TaskDraft: TaskDraft{Title: "SQLite terminal task"}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, AgentInput{Project: project, Scope: "write", Name: "Runner migration Agent"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := store.Authenticate(ctx, agent.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := store.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "https://runner.example",
		PlatformProject: "testing", WorkflowID: "verify", RunnerID: "runner-one", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	ref := RunnerDispatchRef{Project: project, RequestID: "sqlite-terminal"}
	dispatch, err := reserve(ctx, worker, DispatchInput{
		ClaimInput: ClaimInput{Project: project}, TaskID: task.ID, RequestID: ref.RequestID,
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID,
	})
	if err != nil || dispatch == nil {
		t.Fatalf("reserve SQLite Runner dispatch: %v", err)
	}
	if legacy {
		observed := DispatchUpdate{Project: ref.Project, RequestID: ref.RequestID, RunID: "legacy-sqlite-run", Status: "running"}
		if _, err := store.UpdateDispatch(ctx, worker, observed); err != nil {
			t.Fatal(err)
		}
		observed.Status, observed.Result = "succeeded", "Original unmanaged SQLite evidence"
		original, err := store.UpdateDispatch(ctx, worker, observed)
		if err != nil || original.Status != observed.Status || original.KeyedCreation() {
			t.Fatalf("settle unmanaged SQLite Runner result: %+v (%v)", original, err)
		}
		return cutoverTerminalRunner{ref: ref, observed: observed, original: original, worker: agent.Token}
	}
	work, err := store.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("claim SQLite Runner work: %v", err)
	}
	// The first response reports a late result that still needs release. The
	// migration runs after the owner settles that release.
	if _, err := store.db.ExecContext(ctx, `UPDATE tasks SET lease_until=0 WHERE id=?`, task.ID); err != nil {
		t.Fatal(err)
	}
	observed := DispatchUpdate{Status: "succeeded", RunID: "sqlite-run", Result: "Original SQLite evidence"}
	original, err := store.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observed)
	if err != nil || original.Status != observed.Status || !original.ReleasePending {
		t.Fatalf("settle SQLite Runner result: %+v (%v)", original, err)
	}
	settled, err := store.ApplyDispatchObservation(ctx, owner, DispatchControlInput{Project: ref.Project, RequestID: ref.RequestID, Action: "release"}, observed)
	if err != nil || settled.ReleasePending {
		t.Fatalf("release the original SQLite Runner occupancy: %+v (%v)", settled, err)
	}
	return cutoverTerminalRunner{ref: ref, observed: observed, original: original, worker: agent.Token}
}

func verifyPostgresRunnerTerminalCutover(t *testing.T, db *pg.Schema, tenant string, source cutoverTerminalRunner) {
	t.Helper()
	ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: source.ref.Project}, RequestID: source.ref.RequestID}
	in := VerifiedRunnerObservation(source.observed)
	got, err := db.ObserveRunnerDispatch(t.Context(), ref, "fixture_replay", in)
	if err != nil || !reflect.DeepEqual(got, source.original) {
		t.Fatalf("PostgreSQL did not replay the original SQLite terminal response: %+v (%v)", got, err)
	}
	in.Evidence += "\nDifferent fixture evidence"
	_, err = db.ObserveRunnerDispatch(t.Context(), ref, "fixture_replay", in)
	if PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("PostgreSQL did not reject changed Runner evidence: %v", err)
	}
}

func seedNativePostgresTerminal(t *testing.T, runtime *PostgresRuntime, db *pg.Schema, pool *pgxpool.Pool, owner Actor, tenant string, source cutoverTerminalRunner) cutoverTerminalRunner {
	t.Helper()
	ctx := t.Context()
	project := storage.ProjectKey{Tenant: tenant, Project: source.ref.Project}
	tasks, err := runtime.createTasks(ctx, owner, CreateTasksInput{Project: project.Project, RequestID: "create-pg-terminal-task",
		Tasks: []BatchTaskDraft{{Ref: "runner", TaskDraft: TaskDraft{Title: "PostgreSQL terminal task"}}}})
	if err != nil || len(tasks.Tasks) != 1 {
		t.Fatalf("create PostgreSQL Runner task: %v", err)
	}
	target := source.original.Target
	ref := storage.RunnerDispatchRef{ProjectKey: project, RequestID: "postgres-terminal"}
	dispatch, err := db.ReserveRunnerDispatch(ctx, storage.RunnerDispatchReservation{
		TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: project, RequestID: ref.RequestID, TaskID: tasks.Tasks[0].Task.ID, Credential: source.worker},
		BaseURL:          target.BaseURL, PlatformProject: target.PlatformProject, WorkflowID: target.WorkflowID,
		BindingID: target.ID, BindingVersion: target.Version,
	})
	if err != nil || dispatch == nil {
		t.Fatalf("reserve PostgreSQL Runner dispatch: %v", err)
	}
	work, err := db.ClaimRunnerDispatch(ctx, target.BaseURL, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("claim PostgreSQL Runner work: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, tenant, project.Project, dispatch.TaskID); err != nil {
		t.Fatal(err)
	}
	observed := DispatchUpdate{Status: "succeeded", RunID: "postgres-run", Result: "Original PostgreSQL evidence"}
	original, err := db.ObserveRunnerDispatch(ctx, ref, work.ClaimID, VerifiedRunnerObservation(observed))
	if err != nil || original.Status != observed.Status || !original.ReleasePending {
		t.Fatalf("settle PostgreSQL Runner result: %+v (%v)", original, err)
	}
	released, err := db.ApplySettledRunnerControlWithReceipt(ctx, tenant, owner.runtimeCredential, storage.RunnerControlCommand{
		Project: ref.Project, RequestID: ref.RequestID, Action: "release", ControlRequestID: "release-before-return",
	}, original)
	if err != nil || released.ReleasePending {
		t.Fatalf("release PostgreSQL Runner occupancy before returning the database: %v", err)
	}
	return cutoverTerminalRunner{ref: RunnerDispatchRef{Project: ref.Project, RequestID: ref.RequestID}, observed: observed, original: original}
}

func verifyReturnedRunnerTerminalCutover(t *testing.T, db *Store, source cutoverTerminalRunner) {
	t.Helper()
	replay := func(in DispatchUpdate) (Dispatch, error) {
		return db.ObserveRunnerDispatch(t.Context(), source.ref, "fixture_replay", in)
	}
	if !source.original.KeyedCreation() {
		actor, err := db.Authenticate(t.Context(), source.worker, "")
		if err != nil {
			t.Fatal(err)
		}
		replay = func(in DispatchUpdate) (Dispatch, error) {
			return db.UpdateDispatch(t.Context(), actor, in)
		}
	}
	got, err := replay(source.observed)
	if err != nil || !reflect.DeepEqual(got, source.original) {
		t.Fatalf("returned SQLite did not replay the original terminal response: %+v (%v)", got, err)
	}
	changed := source.observed
	changed.Result += "\nDifferent fixture evidence"
	_, err = replay(changed)
	if PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("returned SQLite did not reject changed Runner evidence: %v", err)
	}
}

func TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN")
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || !strings.HasPrefix(endpoint.Path, "/mantis_test_note_") ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a fresh local mantis_test_note_* database with verify-full is required")
	}
	directory := t.TempDir()
	keys := filepath.Join(directory, "fixture-content-keys.json")
	if err := os.WriteFile(keys, []byte(`{"active":"fixture","keys":{"fixture":"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="}}`), 0600); err != nil {
		t.Fatal(err)
	}
	live, err := Open(filepath.Join(directory, "source.sqlite"), Options{ContentKeyFile: keys})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "synthetic-note-receipt-cutover-owner-credential"
	owner, err := live.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	presenceAgent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Presence reporter"})
	if err != nil {
		t.Fatal(err)
	}
	presenceActor, err := live.Authenticate(ctx, presenceAgent.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	firstPresence := IdentityInput{PresenceInput: PresenceInput{Machine: "sqlite-first", Model: "original"}, RequestID: "sqlite-presence"}
	sourcePresence, err := live.reportIdentityInput(ctx, presenceActor, firstPresence)
	if err != nil || sourcePresence.PresenceReceipt == nil {
		t.Fatalf("SQLite presence did not record an original receipt: %v", err)
	}
	sourceLink := RepositoryInput{Project: "demo", Remote: "https://fixture.invalid/team/source.git", RequestID: "source-repository-link"}
	sourceBinding, err := live.LinkRepository(ctx, owner, sourceLink)
	if err != nil {
		t.Fatal(err)
	}
	sourcePlanControl := sourcePlanControlFixture(t, live, owner)
	graphRepo := RepositoryRef{Project: sourceBinding.Project, RepositoryID: sourceBinding.ID}
	initialInventory := int64(0)
	observedCommit := strings.Repeat("a", 40)
	if _, err := live.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: graphRepo, ExpectedVersion: &initialInventory,
		DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: observedCommit}}}); err != nil {
		t.Fatal(err)
	}
	sourceGraph := GraphBuildInput{RepositoryRef: graphRepo, ExpectedCommit: observedCommit,
		Profile: codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("b", 64)}, RequestID: "sqlite-graph-build"}
	sourceBuild, err := live.PrepareGraphBuild(ctx, owner, sourceGraph)
	if err != nil {
		t.Fatal(err)
	}
	sourceFailure := GraphBuildFailure{Code: "indexer_failed", RequestID: "sqlite-graph-failure"}
	sourceFailedBuild, err := live.ReportGraphBuildFailure(ctx, owner, graphRepo, sourceBuild.ID, sourceFailure)
	if err != nil {
		t.Fatal(err)
	}
	created, err := live.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "setup",
		Tasks: []BatchTaskDraft{{Ref: "item", TaskDraft: TaskDraft{Title: "Task with a durable note"}}}})
	if err != nil {
		t.Fatal(err)
	}
	input := TaskNoteInput{Project: "demo", TaskID: created.Tasks[0].Task.ID, Kind: "decision",
		Body: "Recorded in SQLite", RequestID: "source-note"}
	first, err := live.AddTaskNote(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	sourceSubmission := cutoverRegistrationSubmission(t, live, owner, "source-submission")
	sourceRegistration, err := live.BeginRegistration(ctx, sourceSubmission)
	if err != nil {
		t.Fatal(err)
	}
	sourceDecision := RegistrationDecision{Decision: "approve", RequestID: "source-registration"}
	approved, err := live.DecideRegistration(ctx, owner, "demo", sourceRegistration.ID, sourceDecision)
	if err != nil {
		t.Fatal(err)
	}
	sourceClaim := ClaimRegistrationInput{RegistrationReference: sourceRegistration, Proof: sourceSubmission.Proof, RequestID: "source-registration-claim"}
	sourceCredential, err := live.ClaimRegistration(ctx, sourceClaim)
	if err != nil || sourceCredential.Token == "" {
		t.Fatal(err)
	}
	const directProject = "cutover-direct-enrollment"
	if _, err := live.CreateProject(ctx, owner, Project{ID: directProject}); err != nil {
		t.Fatal(err)
	}
	directDraft := AgentInput{Project: directProject, Scope: "read"}
	directInvite, err := live.CreateEnrollment(ctx, owner, directDraft)
	if err != nil {
		t.Fatal(err)
	}
	sourceDirect := EnrollInput{Code: directInvite.Code, Name: "SQLite workstation", Proof: strings.Repeat("a1", 32), RequestID: "source-direct-enrollment"}
	sourceEnrolled, err := live.Enroll(ctx, sourceDirect)
	if err != nil || sourceEnrolled.Token == "" {
		t.Fatalf("SQLite direct enrollment failed: %v", err)
	}
	const renewalSeconds = 45 * 24 * 60 * 60
	sourceRenew := RenewCredentialInput{LifetimeSeconds: renewalSeconds, RequestID: "source-credential-renewal"}
	sourceRenewed, err := live.RenewCredentials(ctx, owner, sourceRegistration.ID, sourceRenew)
	if err != nil || !sourceRenewed.Expires.After(sourceCredential.Expires) {
		t.Fatalf("SQLite credential renewal failed: %v", err)
	}
	rotationDraft := AgentInput{Project: "demo", Name: "Cutover rotation Agent", Scope: "write"}
	sourceRotationAgent, err := live.CreateAgent(ctx, owner, rotationDraft)
	if err != nil {
		t.Fatal(err)
	}
	sourceRunner := DispatchBinding{Project: "demo", BaseURL: "https://runner.example", PlatformProject: "testing",
		WorkflowID: "verify", RunnerID: "source-runner", Enabled: true, RequestID: "source-runner-binding"}
	sourceRunnerResult, err := live.PutDispatchBinding(ctx, owner, sourceRunner)
	if err != nil {
		t.Fatal(err)
	}
	sourceAuto := AutoDispatchPolicy{Project: "demo", BindingID: sourceRunnerResult.ID, AgentID: sourceRotationAgent.ID,
		Enabled: true, RequestID: "source-runner-policy"}
	sourceAutoResult, err := live.PutAutoDispatchPolicy(ctx, owner, sourceAuto)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{Project: "demo"}); err != nil {
		t.Fatal(err)
	}
	const secondaryProject = "permissions"
	sourceProject := Project{ID: secondaryProject, RequestID: "source-project-creation"}
	sourceProjectResult, err := live.CreateProject(ctx, owner, sourceProject)
	if err != nil {
		t.Fatal(err)
	}
	sourceEnrollment := AgentInput{Project: secondaryProject, Scope: "read", RequestID: "source-enrollment-issuance"}
	sourceEnrollmentResult, err := live.CreateApprovalEnrollment(ctx, owner, sourceEnrollment)
	if err != nil {
		t.Fatal(err)
	}
	disabledSource, err := live.CreateAgent(ctx, owner, AgentInput{Project: secondaryProject, Name: "Disabled SQLite Agent"})
	if err != nil {
		t.Fatal(err)
	}
	const sourceDeactivation = "source-agent-deactivation"
	if err := live.revokeAgent(ctx, owner, disabledSource.ID, sourceDeactivation); err != nil {
		t.Fatal(err)
	}
	sourceReplacement, err := live.RotateCredentials(ctx, owner, disabledSource.ID, RotateCredentialInput{})
	if err != nil {
		t.Fatal(err)
	}
	const ruleSlug = "transferred-project-rules"
	sourceRuleSet := RuleSetInput{Slug: ruleSlug, Name: "Transferred project rules", RequestID: "source-rule-set"}
	sourceRuleSetResult, err := live.CreateRuleSet(ctx, owner, sourceRuleSet)
	if err != nil {
		t.Fatal(err)
	}
	initialRevision := 0
	sourceRuleDraft := RuleFileInput{RuleSet: ruleSlug, LogicalPath: "AGENTS.md",
		Body: "Validate migrated rules.", ExpectedVersion: &initialRevision, RequestID: "source-rule-draft"}
	sourceDraftResult, err := live.PutRuleFile(ctx, owner, sourceRuleDraft)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.ReleaseRuleSet(ctx, owner, RuleSetReleaseInput{RuleSet: ruleSlug, ExpectedRelease: &initialRevision,
		RequestID: "release-transferred-project-rules"}); err != nil {
		t.Fatal(err)
	}
	sourceLegacyPublish := RuleInput{Slug: "migrated-literal-checklist", Body: "Keep {{value}} literal.", RequestID: "source-legacy-publish"}
	sourceLegacy, err := live.PublishRule(ctx, owner, sourceLegacyPublish)
	if err != nil {
		t.Fatal(err)
	}
	sourceLegacyPin := RuleBinding{Project: secondaryProject, Slug: sourceLegacy.Slug, Version: &sourceLegacy.Version, RequestID: "source-legacy-pin"}
	sourcePin, err := live.BindRule(ctx, owner, sourceLegacyPin)
	if err != nil {
		t.Fatal(err)
	}
	sourceVars := ProjectRuleVariablesInput{Project: secondaryProject, Name: "SQLite variables", Variables: map[string]any{"suite": "sqlite"},
		ExpectedRevision: &initialRevision, RequestID: "source-rule-variables"}
	sourceVarsResult, err := live.SetProjectRuleVariables(ctx, owner, sourceVars)
	if err != nil {
		t.Fatal(err)
	}
	sourceBindingEdit := RuleSetBinding{Project: secondaryProject, RuleSet: ruleSlug, Priority: 3,
		Expected: &RuleSetBindingExpectation{}, RequestID: "source-rule-binding"}
	sourceBindingResult, err := live.BindRuleSet(ctx, owner, sourceBindingEdit)
	if err != nil {
		t.Fatal(err)
	}
	ruleEditor, err := live.CreateAgent(ctx, owner, AgentInput{Project: secondaryProject, Name: "Rule override editor", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	enabled, ruleGrantVersion := true, int64(0)
	sourceRuleGrant := RuleGrantInput{RuleGrantActor: RuleGrantActor{Project: secondaryProject, AgentID: ruleEditor.ID},
		Resource: projectRuleResource, ResourceID: secondaryProject, Action: editRuleOverride, Channel: accessREST,
		Enabled: &enabled, ExpectedVersion: &ruleGrantVersion, RequestID: "source-rule-grant"}
	originalRuleGrant, err := live.PutRuleGrant(ctx, owner, sourceRuleGrant)
	if err != nil {
		t.Fatal(err)
	}
	editor := ruleEditor.Actor
	editor.accessChannel = accessREST
	sourceOverride := RuleOverrideInput{Project: secondaryProject, LogicalPath: "overrides/checklist.md",
		ExpectedVersion: &initialRevision, Body: "SQLite delegated override.", RequestID: "source-rule-override"}
	originalOverride, err := live.PutProjectRuleOverride(ctx, editor, sourceOverride)
	if err != nil {
		t.Fatal(err)
	}
	sourceChecklist := ImportInput{Project: secondaryProject, Change: "source-checklist", RequestID: "source-checklist-original",
		Entries: []ImportEntry{{Key: "1.1", Title: "Source checklist", Fingerprint: hash("Source checklist")}}}
	sourceChecklistTasks, err := live.Import(ctx, owner, sourceChecklist)
	if err != nil || len(sourceChecklistTasks) != 1 {
		t.Fatalf("SQLite checklist fixture failed: %v", err)
	}
	sourceCreation := ReviewerInput{Project: secondaryProject, Name: "Original SQLite reviewer", RequestID: "source-creation"}
	sourceCreated, err := live.CreateReviewer(ctx, owner, sourceCreation)
	if err != nil || sourceCreated.Token == "" || !sourceCreated.Reviewer {
		t.Fatalf("SQLite keyed Reviewer creation failed: %v", err)
	}
	sourceGrant := storage.ProjectGrantCommand{AgentID: sourceRotationAgent.ID, RequestID: "source-project-grant",
		Grant: storage.AgentProjectGrant{Project: secondaryProject, Scope: "write", Enabled: true}}
	granted, err := live.putProjectGrant(ctx, owner, sourceGrant)
	if err != nil || granted.Version != 1 {
		t.Fatalf("SQLite project grant fixture failed: %+v (%v)", granted, err)
	}
	sourceRotation := RotateCredentialInput{GraceSeconds: 300, LifetimeSeconds: 3600, RequestID: "source-credential-rotation"}
	sourceRotated, err := live.RotateCredentials(ctx, owner, sourceRotationAgent.ID, sourceRotation)
	if err != nil || sourceRotated.Token == "" {
		t.Fatalf("SQLite credential rotation failed: %v", err)
	}
	sourceIssue := IssueCredentialInput{Label: "Source independent token", LifetimeSeconds: 3600, RequestID: "source-credential-issuance"}
	sourceIssued, err := live.IssueCredential(ctx, owner, sourceRotationAgent.ID, sourceIssue)
	if err != nil || sourceIssued.Token == "" {
		t.Fatalf("SQLite credential issuance failed: %v", err)
	}
	sourceRevoked, err := live.IssueCredential(ctx, owner, sourceRotationAgent.ID, IssueCredentialInput{Label: "Source obsolete token"})
	if err != nil {
		t.Fatal(err)
	}
	const sourceRevoke = "source-credential-revocation"
	if err := live.revokeCredential(ctx, owner, sourceRotationAgent.ID, sourceRevoked.TokenID, sourceRevoke); err != nil {
		t.Fatal(err)
	}
	checkpoint, firstCheckpoint, sourceHeartbeat, firstHeartbeat, workerToken := seedCutoverLeaseCommands(t, live, owner, ownerToken)
	sourceRecovery := PrepareResumeInput{Project: checkpoint.Project, TaskID: checkpoint.TaskID,
		LeaseGeneration: checkpoint.LeaseGeneration, RequestID: "source-recovery-preparation"}
	sourceTerminal := seedSQLiteTerminalCutover(t, live, owner, ownerToken, false)
	legacyTerminal := seedSQLiteTerminalCutover(t, live, owner, ownerToken, true)
	worker, err := live.Authenticate(ctx, sourceTerminal.worker, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	targetBinding := sourceTerminal.original.Target
	emptySelection := DispatchInput{ClaimInput: ClaimInput{Project: sourceTerminal.ref.Project, Labels: []string{"after-cutover"}},
		RequestID: "empty-before-cutover", BaseURL: targetBinding.BaseURL, PlatformProject: targetBinding.PlatformProject, WorkflowID: targetBinding.WorkflowID}
	if got, err := live.ReserveKeyedDispatch(ctx, worker, emptySelection); err != nil || got != nil {
		t.Fatalf("save the SQLite empty Runner receipt: %+v (%v)", got, err)
	}
	sourceSchema := sqlite.NewSchema(live.db, nil)
	phase, err := sourceSchema.Cutover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sourceSchema.ChangeCutover(ctx, "freeze", "to-postgres", phase.Epoch); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(directory, "bundle")
	if _, err := live.Backup(ctx, bundle); err != nil {
		t.Fatal(err)
	}

	schema, err := pg.Open(ctx, dsn, pg.Options{ContentKeyFile: keys, GraphBlobDir: filepath.Join(directory, "graphs")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = schema.Close() })
	const tenant = "note-fixture"
	stage, err := StageSQLiteCutover(ctx, schema, tenant, bundle, keys)
	if err != nil {
		t.Fatal(err)
	}
	if stage.Copied["runner_terminal_receipts"] != 2 {
		t.Fatalf("SQLite Runner terminal receipt was not staged: copied=%d deferred=%v", stage.Copied["runner_terminal_receipts"], stage.Deferred)
	}
	if stage.Copied["cutover_task_receipts"] != 8 {
		t.Fatalf("missing imported task command receipts including Runner task creation: %v", stage.Copied["cutover_task_receipts"])
	}
	if stage.Copied["registration_command_receipts"] != 2 {
		t.Fatalf("missing imported registration receipt: %v", stage.Copied["registration_command_receipts"])
	}
	if stage.Copied["registration_claim_receipts"] != 2 {
		t.Fatalf("missing imported registration claim receipt: %v", stage.Copied["registration_claim_receipts"])
	}
	if stage.Copied["identity_presence_receipts"] != 1 {
		t.Fatalf("missing imported presence receipt: %v", stage.Copied["identity_presence_receipts"])
	}
	if stage.Copied["credential_renewal_receipts"] != 1 {
		t.Fatalf("missing imported credential renewal receipt: %v", stage.Copied["credential_renewal_receipts"])
	}
	if stage.Copied["credential_rotation_receipts"] != 1 {
		t.Fatalf("missing imported credential rotation receipt: %v", stage.Copied["credential_rotation_receipts"])
	}
	if stage.Copied["credential_issuance_receipts"] != 1 {
		t.Fatalf("missing imported credential issuance receipt: %v", stage.Copied["credential_issuance_receipts"])
	}
	if stage.Copied["credential_revocation_receipts"] != 1 {
		t.Fatalf("missing imported credential revocation receipt: %v", stage.Copied["credential_revocation_receipts"])
	}
	if stage.Copied["repository_link_receipts"] != 1 {
		t.Fatalf("missing imported repository link receipt: %v", stage.Copied["repository_link_receipts"])
	}
	if stage.Copied["project_grant_receipts"] != 1 {
		t.Fatalf("missing imported project grant receipt: %v", stage.Copied["project_grant_receipts"])
	}
	if stage.Copied["agent_creation_receipts"] != 1 {
		t.Fatalf("missing imported Agent creation receipt: %v", stage.Copied["agent_creation_receipts"])
	}
	if stage.Copied["checklist_import_receipts"] != 2 {
		t.Fatalf("missing imported checklist receipt header or fragment: %v", stage.Copied["checklist_import_receipts"])
	}
	if stage.Copied["provisioning_receipts"] != 2 {
		t.Fatalf("expected both provisioning receipts, got %d", stage.Copied["provisioning_receipts"])
	}
	if stage.Copied["agent_deactivation_receipts"] != 1 {
		t.Fatalf("expected the SQLite Agent deactivation receipt, got %d", stage.Copied["agent_deactivation_receipts"])
	}
	if stage.Copied["rule_project_edit_receipts"] != 5 || stage.Copied["legacy_rule_publish_receipts"] != 1 {
		t.Fatalf("SQLite rule edit or legacy publication receipt coverage differs: %d / %d",
			stage.Copied["rule_project_edit_receipts"], stage.Copied["legacy_rule_publish_receipts"])
	}
	if stage.Copied["rule_catalog_receipts"] != 2 {
		t.Fatalf("expected two SQLite rule catalog receipts, got %d", stage.Copied["rule_catalog_receipts"])
	}
	if stage.Copied["runner_settings_receipts"] != 3 {
		t.Fatalf("expected both SQLite Runner settings receipts and the empty reservation, got %d", stage.Copied["runner_settings_receipts"])
	}
	if stage.Copied["graph_build_receipts"] != 2 {
		t.Fatalf("expected the original SQLite graph build and failure receipts, got %d", stage.Copied["graph_build_receipts"])
	}
	if stage.Copied["task_recovery_preparation_receipts"] != 1 {
		t.Fatalf("missing SQLite recovery preparation receipt: %v", stage.Copied)
	}
	if stage.Copied["plan_control_receipts"] != 3 {
		t.Fatalf("expected three SQLite plan control receipts, got %d", stage.Copied["plan_control_receipts"])
	}
	stage, err = schema.SealableCutover(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := sourceSchema.SealCutover(ctx, *stage.Source, stage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema.ActivateCutover(ctx, tenant, stage.TargetID, ownerToken, *stage.Source, *sealed.Seal); err != nil {
		t.Fatal(err)
	}
	verifyPostgresRunnerTerminalCutover(t, schema, tenant, sourceTerminal)
	verifyPostgresRunnerTerminalCutover(t, schema, tenant, legacyTerminal)
	emptyProject := storage.ProjectKey{Tenant: tenant, Project: emptySelection.Project}
	newDraft := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: emptyProject, Credential: ownerToken},
		RequestID: "late-runner-cutover-task", InputSHA256: hash("late-runner-cutover-task"),
		Drafts: []storage.RuntimeTaskDraft{{Ref: "new", Title: "Eligible after SQLite cutover", Labels: emptySelection.Labels}}}
	if _, err := schema.CreateRuntimeTasks(ctx, newDraft); err != nil {
		t.Fatal(err)
	}
	importedEmpty := runnerReservation(emptyProject, emptySelection)
	importedEmpty.Credential = sourceTerminal.worker
	if got, err := schema.ReserveRunnerDispatch(ctx, importedEmpty); err != nil || got != nil {
		t.Fatalf("SQLite empty reservation started new work after migration: %+v (%v)", got, err)
	}
	importedEmpty.Labels = []string{"different"}
	if _, err := schema.ReserveRunnerDispatch(ctx, importedEmpty); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("different migrated empty reservation parameters were accepted: %v", err)
	}
	runtime, err := NewPostgresRuntime(ctx, schema, tenant, ownerToken, "")
	if err != nil {
		t.Fatal(err)
	}
	pgOwner, err := runtime.authenticate(ctx, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	pgPresenceActor, err := runtime.authenticate(ctx, presenceAgent.Token)
	if err != nil {
		t.Fatal(err)
	}
	nativePresenceInput := IdentityInput{PresenceInput: PresenceInput{Machine: "postgres-latest", Model: "newer"}, RequestID: "postgres-presence"}
	nativePresence, err := runtime.reportIdentityInput(ctx, pgPresenceActor, nativePresenceInput)
	if err != nil || nativePresence.PresenceReceipt == nil {
		t.Fatalf("expected a native PostgreSQL presence receipt: %v", err)
	}
	replayedPresence, err := runtime.reportIdentityInput(ctx, pgPresenceActor, firstPresence)
	if err != nil || !reflect.DeepEqual(replayedPresence.PresenceReceipt, sourcePresence.PresenceReceipt) {
		t.Fatalf("PostgreSQL changed the SQLite presence receipt: %v", err)
	}
	runnerKey := runtime.projectKey("demo")
	if prior, err := schema.PutRunnerBinding(ctx, runnerKey, ownerToken, sourceRunner); err != nil || prior != sourceRunnerResult {
		t.Fatalf("PostgreSQL changed the SQLite Runner binding receipt: %+v (%v)", prior, err)
	}
	if prior, err := schema.PutRunnerAutoPolicy(ctx, runnerKey, ownerToken, sourceAuto); err != nil || prior != sourceAutoResult {
		t.Fatalf("PostgreSQL changed the SQLite automatic policy receipt: %+v (%v)", prior, err)
	}
	if policy, err := schema.ReadRunnerAutoPolicy(ctx, runnerKey, ownerToken); err != nil || policy.Enabled {
		t.Fatalf("PostgreSQL replay changed the stored disabled policy: %+v (%v)", policy, err)
	}
	if original, err := runtime.createProject(ctx, pgOwner, sourceProject); err != nil || original != sourceProjectResult {
		t.Fatalf("PostgreSQL changed the original SQLite project: %v", err)
	}
	recoveredEnrollment, err := runtime.CreateApprovalEnrollment(ctx, pgOwner, sourceEnrollment)
	assertEnrollmentReceipt(t, recoveredEnrollment, sourceEnrollmentResult, err)
	if err := runtime.revokeAgent(ctx, pgOwner, disabledSource.ID, sourceDeactivation); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.authenticate(ctx, sourceReplacement.Token); err != nil {
		t.Fatalf("replaying the SQLite deactivation revoked a replacement in PostgreSQL: %v", err)
	}
	if _, err := runtime.authenticate(ctx, disabledSource.Token); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("source credential became active after migration: %v", err)
	}
	if replay, err := runtime.setProjectRuleVariables(ctx, pgOwner, sourceVars); err != nil || !reflect.DeepEqual(replay, sourceVarsResult) {
		t.Fatalf("PostgreSQL changed the SQLite variables receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.bindRuleSet(ctx, pgOwner, sourceBindingEdit); err != nil || !reflect.DeepEqual(replay, sourceBindingResult) {
		t.Fatalf("PostgreSQL changed the SQLite binding receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.createRuleSet(ctx, pgOwner, sourceRuleSet); err != nil || !reflect.DeepEqual(replay, sourceRuleSetResult) {
		t.Fatalf("PostgreSQL changed the SQLite rule set creation receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.putRuleFile(ctx, pgOwner, sourceRuleDraft); err != nil || !reflect.DeepEqual(replay, sourceDraftResult) {
		t.Fatalf("PostgreSQL changed the SQLite rule draft receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.publishLegacyRule(ctx, pgOwner, sourceLegacyPublish); err != nil || !reflect.DeepEqual(replay, sourceLegacy) {
		t.Fatalf("PostgreSQL changed the SQLite legacy publication receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.bindLegacyRule(ctx, pgOwner, sourceLegacyPin); err != nil || !reflect.DeepEqual(replay, sourcePin) {
		t.Fatalf("PostgreSQL changed the SQLite legacy pin receipt: %+v (%v)", replay, err)
	}
	restContext := storage.WithCredentialRequestChannel(ctx, accessREST)
	pgEditor, err := runtime.authenticate(restContext, ruleEditor.Token)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := runtime.putRuleGrant(ctx, pgOwner, sourceRuleGrant); err != nil || replay != originalRuleGrant {
		t.Fatalf("PostgreSQL changed the SQLite rule grant receipt: %+v (%v)", replay, err)
	}
	if replay, err := runtime.putProjectRuleOverride(restContext, pgEditor, sourceOverride); err != nil || !reflect.DeepEqual(replay, originalOverride) {
		t.Fatalf("PostgreSQL changed the SQLite delegated override receipt: %+v (%v)", replay, err)
	}
	if replayed, err := runtime.putProjectGrant(ctx, pgOwner, sourceGrant); err != nil || replayed != granted {
		t.Fatalf("PostgreSQL did not recover the SQLite grant: %+v (%v)", replayed, err)
	}
	sourceAgentInput := AgentInput{Project: sourceCreation.Project, Name: sourceCreation.Name, RequestID: sourceCreation.RequestID}
	replayedCreation, err := runtime.createReviewer(ctx, pgOwner, sourceAgentInput)
	assertCreatedAgentReceipt(t, replayedCreation, sourceCreated, err)
	checklistReplay, err := runtime.importPlan(ctx, pgOwner, sourceChecklist)
	assertChecklistReceipt(t, checklistReplay, sourceChecklistTasks, err)
	fromSQLite, err := runtime.addTaskNote(ctx, pgOwner, input)
	if err != nil || len(fromSQLite.Notes) != 1 || fromSQLite.Notes[0] != first.Notes[0] {
		t.Fatalf("SQLite receipt replay on PostgreSQL: %v, notes=%d", err, len(fromSQLite.Notes))
	}

	replayedDecision, err := runtime.DecideRegistration(ctx, pgOwner, "demo", sourceRegistration.ID, sourceDecision)
	assertRegistrationReceipt(t, replayedDecision, approved, err)
	replayedClaim, err := runtime.ClaimRegistration(ctx, sourceClaim)
	assertCutoverClaim(t, replayedClaim, sourceCredential, err)
	replayedDirect, err := runtime.Enroll(ctx, sourceDirect)
	assertCutoverClaim(t, replayedDirect, sourceEnrolled, err)
	replayedRenewal, err := runtime.renewRuntimeCredential(ctx, pgOwner, sourceRegistration.ID, sourceRenew)
	assertCutoverRenewal(t, replayedRenewal, sourceRenewed, err)
	replayedRotation, err := runtime.rotateRuntimeCredential(ctx, pgOwner, sourceRotationAgent.ID, sourceRotation)
	assertCutoverRotation(t, replayedRotation, sourceRotated, err)
	replayedIssue, err := runtime.IssueCredential(ctx, pgOwner, sourceRotationAgent.ID, sourceIssue)
	assertCutoverIssuance(t, replayedIssue, sourceIssued, err)
	sourceLink.Remote = "git@fixture.invalid:team/source.git"
	if got, err := runtime.linkRepository(ctx, pgOwner, sourceLink); err != nil || got != sourceBinding {
		t.Fatalf("PostgreSQL did not recover the SQLite binding: %v", err)
	}
	changedLink := sourceLink
	changedLink.OpenSpecRoot = "changed"
	if _, err := runtime.linkRepository(ctx, pgOwner, changedLink); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("PostgreSQL reused the SQLite request for a different checkout: %v", err)
	}
	if err := runtime.revokeCredential(ctx, pgOwner, sourceRotationAgent.ID, sourceRevoked.TokenID, sourceRevoke); err != nil {
		t.Fatal(err)
	}
	if err := runtime.revokeCredential(ctx, pgOwner, sourceRotationAgent.ID, sourceIssued.TokenID, sourceRevoke); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("PostgreSQL did not preserve the SQLite request binding: %v", err)
	}
	changedRenewal := sourceRenew
	changedRenewal.LifetimeSeconds++
	if _, err := runtime.renewRuntimeCredential(ctx, pgOwner, sourceRegistration.ID, changedRenewal); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("imported renewal accepted a changed lifetime: %v", err)
	}
	changedDecision := sourceDecision
	changedDecision.Decision = "reject"
	if _, err := runtime.DecideRegistration(ctx, pgOwner, "demo", sourceRegistration.ID, changedDecision); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed decision reused an imported request ID: %v", err)
	}
	migratedSubmission, err := runtime.BeginRegistration(ctx, sourceSubmission)
	if err != nil || migratedSubmission != sourceRegistration {
		t.Fatalf("PostgreSQL lost the SQLite submission reference: %v", err)
	}
	wrongProof := sourceSubmission
	wrongProof.Proof = strings.Repeat("d", 64)
	if _, err := runtime.BeginRegistration(ctx, wrongProof); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("the imported submission accepted the wrong proof: %v", err)
	}
	nativeSubmission := cutoverRegistrationSubmission(t, runtime, pgOwner, "native-submission")
	pgWorker, err := runtime.authenticate(ctx, workerToken)
	if err != nil {
		t.Fatal(err)
	}
	got, err := runtime.saveSnapshot(ctx, pgWorker, checkpoint)
	assertCutoverCheckpoint(t, got, firstCheckpoint, err)
	stale := checkpoint
	stale.RequestID = "stale-sqlite-lease"
	if _, err := runtime.saveSnapshot(ctx, pgWorker, stale); PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("old lease could write a new checkpoint: %v", err)
	}
	assertRetiredPreparation(t, sourceRecovery, func(input PrepareResumeInput) (ResumeCredential, error) {
		return runtime.prepareResume(ctx, pgWorker, input)
	})
	beat, err := runtime.heartbeat(ctx, pgWorker, heartbeatRuleInput{HeartbeatInput: sourceHeartbeat})
	assertCutoverHeartbeat(t, beat.TaskDetail, firstHeartbeat, err)
	staleHeartbeat := sourceHeartbeat
	staleHeartbeat.RequestID = "stale-heartbeat"
	if _, err := runtime.heartbeat(ctx, pgWorker, heartbeatRuleInput{HeartbeatInput: staleHeartbeat}); PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("old lease could issue a fresh heartbeat: %v", err)
	}
	issued, err := runtime.createAgent(ctx, pgOwner, AgentInput{Project: checkpoint.Project, Name: "PostgreSQL Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	nativeWorker, err := runtime.authenticate(ctx, issued.Token)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := runtime.claimTask(ctx, nativeWorker, ClaimTaskInput{
		Project: checkpoint.Project, TaskID: checkpoint.TaskID, RequestID: "target-checkpoint-claim",
	})
	if err != nil || claimed == nil {
		t.Fatalf("claiming migrated task in PostgreSQL: %v", err)
	}
	nativeRecovery := PrepareResumeInput{Project: claimed.Project, TaskID: claimed.ID,
		LeaseGeneration: claimed.LeaseGeneration, RequestID: "target-recovery-preparation"}
	nativeCheckpoint := cutoverSnapshotInput(claimed, "Native PostgreSQL checkpoint", "target-checkpoint")
	secondCheckpoint, err := runtime.saveSnapshot(ctx, nativeWorker, nativeCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	got, err = runtime.saveSnapshot(ctx, nativeWorker, nativeCheckpoint)
	assertCutoverCheckpoint(t, got, secondCheckpoint, err)
	native := input
	native.RequestID = "target-note"
	native.Body = "Recorded in PostgreSQL"
	second, err := runtime.addTaskNote(ctx, pgOwner, native)
	if err != nil || len(second.Notes) != 2 {
		t.Fatalf("native PostgreSQL note: %v, notes=%d", err, len(second.Notes))
	}
	if retry, err := runtime.addTaskNote(ctx, pgOwner, native); err != nil || len(retry.Notes) != 2 {
		t.Fatalf("expected a native replay without another note: %v, notes=%d", err, len(retry.Notes))
	}
	changed := native
	changed.Body = "Different command"
	if _, err := runtime.addTaskNote(ctx, pgOwner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("expected conflict on changed note: %v", err)
	}

	// Prove a receipt failure rolls back the prior note and event.
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_recovery
		CHECK (kind <> 'prepare-task-recovery') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	if ticket, err := runtime.prepareResume(ctx, nativeWorker, nativeRecovery); err == nil || ticket.RecoveryToken != "" {
		t.Fatal("failed recovery receipt returned a ticket")
	}
	var rolledBack bool
	if err := db.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM mantis.task_lease_recoveries WHERE task_id=$1 AND lease_generation=$2)
		AND NOT EXISTS(SELECT 1 FROM mantis.project_events WHERE task_id=$1 AND kind=$3 AND actor=$4)`,
		claimed.ID, claimed.LeaseGeneration, storage.TaskRecoveryPreparedEvent, nativeWorker.ID).Scan(&rolledBack); err != nil || !rolledBack {
		t.Fatalf("receipt failure left the current digest or audit event: %v", err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_recovery`); err != nil {
		t.Fatal(err)
	}
	if ticket, err := runtime.prepareResume(ctx, nativeWorker, nativeRecovery); err != nil || ticket.RecoveryToken == "" {
		t.Fatalf("PostgreSQL could not retry the rolled-back preparation: %v", err)
	}
	nativeRunner := sourceRunner
	nativeRunner.RunnerID, nativeRunner.RequestID = "postgres-runner", "native-runner-binding"
	nativeAuto := sourceAuto
	nativeAuto.RequestID = "native-runner-policy"
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_runner_settings CHECK (kind NOT IN ('runner-binding-write','runner-auto-policy-write')) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	if prior, err := runtime.PrepareGraphBuild(ctx, pgOwner, sourceGraph); err != nil || prior != sourceBuild {
		t.Fatalf("PostgreSQL changed the SQLite preparation receipt: %+v (%v)", prior, err)
	}
	if prior, err := runtime.ReportGraphBuildFailure(ctx, pgOwner, graphRepo, sourceBuild.ID, sourceFailure); err != nil || prior != sourceFailedBuild {
		t.Fatalf("PostgreSQL changed the SQLite failure receipt: %+v (%v)", prior, err)
	}
	pgGraph, pgBuild, pgFailure, pgFailedBuild, pgReplacement := nativeGraphBuildReceipts(t, db, runtime, pgOwner, sourceGraph)
	if stage, err := runtime.startPlanStage(ctx, pgOwner, sourcePlanControl.start); err != nil || stage != sourcePlanControl.stage {
		t.Fatalf("PostgreSQL lost the historical SQLite stage: %+v (%v)", stage, err)
	}
	if replay, err := runtime.previewPlanBundle(ctx, pgOwner, sourcePlanControl.inline); err != nil || !reflect.DeepEqual(replay, sourcePlanControl.preview) {
		t.Fatalf("PostgreSQL changed the original SQLite inline preview: %+v (%v)", replay, err)
	}
	if _, err := runtime.reviewPlanConflict(ctx, pgOwner, sourcePlanControl.review); err != nil {
		t.Fatal(err)
	}
	if pending, err := runtime.listPlanConflicts(ctx, pgOwner, sourcePlanControl.review.PlanImportHistoryInput); err != nil || len(pending) != 1 || pending[0].ID != sourcePlanControl.review.ID {
		t.Fatalf("PostgreSQL historical review hid a recurring SQLite conflict: %+v (%v)", pending, err)
	}
	nativePlanControl := nativePlanControlFixture(t, db, schema, runtime, pgOwner, ownerToken)

	var runnerEventsBefore, runnerEventsAfter int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id='demo' AND kind LIKE 'dispatch_%'`, tenant).Scan(&runnerEventsBefore); err != nil {
		t.Fatal(err)
	}
	if _, err := schema.PutRunnerBinding(ctx, runnerKey, ownerToken, nativeRunner); err == nil {
		t.Fatal("faulted Runner binding receipt did not roll back the command")
	}
	if _, err := schema.PutRunnerAutoPolicy(ctx, runnerKey, ownerToken, nativeAuto); err == nil {
		t.Fatal("faulted automatic policy receipt did not roll back the command")
	}
	var activeRunner string
	var bindingVersion int
	if err := db.QueryRow(ctx, `SELECT runner_id,version FROM mantis.runner_bindings WHERE tenant_id=$1 AND project_id='demo' AND id=$2`, tenant, sourceRunnerResult.ID).Scan(&activeRunner, &bindingVersion); err != nil || activeRunner != sourceRunnerResult.RunnerID || bindingVersion != sourceRunnerResult.Version {
		t.Fatalf("receipt failure changed the Runner binding: %s v%d (%v)", activeRunner, bindingVersion, err)
	}
	if policy, err := schema.ReadRunnerAutoPolicy(ctx, runnerKey, ownerToken); err != nil || policy.Enabled {
		t.Fatalf("receipt failure enabled automatic policy: %+v (%v)", policy, err)
	}
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id='demo' AND kind LIKE 'dispatch_%'`, tenant).Scan(&runnerEventsAfter); err != nil || runnerEventsAfter != runnerEventsBefore {
		t.Fatalf("receipt failure appended dispatch events: %d to %d (%v)", runnerEventsBefore, runnerEventsAfter, err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_runner_settings`); err != nil {
		t.Fatal(err)
	}
	nativeRunnerResult, err := schema.PutRunnerBinding(ctx, runnerKey, ownerToken, nativeRunner)
	if err != nil || nativeRunnerResult.Version != sourceRunnerResult.Version+1 {
		t.Fatalf("expected the replacement Runner binding: %+v (%v)", nativeRunnerResult, err)
	}
	nativeAutoResult, err := schema.PutRunnerAutoPolicy(ctx, runnerKey, ownerToken, nativeAuto)
	if err != nil || nativeAutoResult.BindingVersion != nativeRunnerResult.Version {
		t.Fatalf("expected the replacement automatic policy: %+v (%v)", nativeAutoResult, err)
	}
	if _, err := schema.PutRunnerAutoPolicy(ctx, runnerKey, ownerToken, AutoDispatchPolicy{}); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts ADD CONSTRAINT test_fail_note_receipt CHECK (
		request_id NOT IN ('faulted-note','faulted-checkpoint','faulted-heartbeat','faulted-registration','faulted-submission','faulted-claim','faulted-direct-enrollment','faulted-renewal','faulted-rotation','faulted-issuance','faulted-revocation','faulted-repository-link','faulted-project-grant','faulted-agent-creation','faulted-project-creation','faulted-enrollment-issuance','faulted-agent-deactivation','faulted-rule-variables','faulted-rule-binding')
		AND request_id NOT IN ('faulted-rule-override','faulted-rule-grant','faulted-legacy-binding')
		AND NOT (request_id='faulted-checklist-import' AND kind='checklist-import'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.legacy_rule_publish_receipts ADD CONSTRAINT test_legacy_receipt_failure
		CHECK (request_id<>'faulted-legacy-publish')`); err != nil {
		t.Fatal(err)
	}
	nativeLegacyPublish := RuleInput{Slug: sourceLegacy.Slug, Body: "PostgreSQL legacy revision.", RequestID: "faulted-legacy-publish"}
	nativeLegacyFollow := RuleBinding{Project: secondaryProject, Slug: sourceLegacy.Slug, RequestID: "faulted-legacy-binding"}
	if _, err := runtime.publishLegacyRule(ctx, pgOwner, nativeLegacyPublish); err == nil {
		t.Fatal("a failed receipt committed a legacy publication")
	}
	if _, err := runtime.bindLegacyRule(ctx, pgOwner, nativeLegacyFollow); err == nil {
		t.Fatal("a failed receipt replaced a legacy pin")
	}
	var legacyRevision, legacyPinVersion int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT max(version) FROM mantis.rules WHERE tenant_id=$1 AND slug=$2),
		(SELECT version FROM mantis.rule_bindings WHERE tenant_id=$1 AND slug=$2 AND project_id=$3)`,
		tenant, sourceLegacy.Slug, secondaryProject).Scan(&legacyRevision, &legacyPinVersion); err != nil ||
		legacyRevision != sourceLegacy.Version || legacyPinVersion != *sourcePin.Version {
		t.Fatalf("failed legacy receipts changed the rule or its pin: %d / %d (%v)", legacyRevision, legacyPinVersion, err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.legacy_rule_publish_receipts DROP CONSTRAINT test_legacy_receipt_failure`); err != nil {
		t.Fatal(err)
	}
	nativeLegacy, err := runtime.publishLegacyRule(ctx, pgOwner, nativeLegacyPublish)
	if err != nil || nativeLegacy.Version != sourceLegacy.Version+1 {
		t.Fatalf("failed legacy publication could not be retried after rollback: %+v (%v)", nativeLegacy, err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.rule_catalog_receipts ADD CONSTRAINT test_catalog_receipt_failure
		CHECK (request_id NOT IN ('faulted-rule-set','faulted-rule-draft'))`); err != nil {
		t.Fatal(err)
	}
	nativeRuleSet := RuleSetInput{Slug: "native-rule-set", Name: "PostgreSQL rule set", RequestID: "faulted-rule-set"}
	nativeRuleDraft := RuleFileInput{RuleSet: ruleSlug, LogicalPath: sourceRuleDraft.LogicalPath,
		Body: "Newer PostgreSQL draft.", ExpectedVersion: &sourceDraftResult.Version, RequestID: "faulted-rule-draft"}
	if _, err := runtime.createRuleSet(ctx, pgOwner, nativeRuleSet); err == nil {
		t.Fatal("a failed receipt committed the new rule set")
	}
	if _, err := runtime.putRuleFile(ctx, pgOwner, nativeRuleDraft); err == nil {
		t.Fatal("a failed receipt committed the draft")
	}
	var rejectedRuleSet, rejectedDraft bool
	if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.rule_sets WHERE tenant_id=$1 AND slug=$2),
		EXISTS(SELECT 1 FROM mantis.rule_file_versions WHERE tenant_id=$1 AND slug=$3 AND version>$4)`,
		tenant, nativeRuleSet.Slug, ruleSlug, sourceDraftResult.Version).Scan(&rejectedRuleSet, &rejectedDraft); err != nil ||
		rejectedRuleSet || rejectedDraft {
		t.Fatalf("rule catalog receipt failure left state: set=%t draft=%t (%v)", rejectedRuleSet, rejectedDraft, err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.rule_catalog_receipts DROP CONSTRAINT test_catalog_receipt_failure`); err != nil {
		t.Fatal(err)
	}
	nativeRuleSetResult, err := runtime.createRuleSet(ctx, pgOwner, nativeRuleSet)
	if err != nil {
		t.Fatal(err)
	}
	nativeRuleDraftResult, err := runtime.putRuleFile(ctx, pgOwner, nativeRuleDraft)
	if err != nil || nativeRuleDraftResult.Version != 2 {
		t.Fatalf("failed PostgreSQL draft could not be retried after rollback: %+v (%v)", nativeRuleDraftResult, err)
	}
	changed.RequestID = "faulted-note"
	if _, err := runtime.addTaskNote(ctx, pgOwner, changed); err == nil {
		t.Fatal("injected receipt failure unexpectedly succeeded")
	}
	failedCheckpoint := nativeCheckpoint
	failedCheckpoint.RequestID = "faulted-checkpoint"
	failedCheckpoint.Snapshot.NextStep = "A rollback must preserve the native checkpoint"
	if _, err := runtime.saveSnapshot(ctx, nativeWorker, failedCheckpoint); err == nil {
		t.Fatal("injected checkpoint receipt failure unexpectedly succeeded")
	}
	currentCheckpoint, err := runtime.getTask(ctx, pgOwner, nativeCheckpoint.Project, nativeCheckpoint.TaskID)
	assertCutoverCheckpoint(t, currentCheckpoint, secondCheckpoint, err)
	var snapshotEvents int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND kind='snapshot_saved'`, tenant, checkpoint.Project).
		Scan(&snapshotEvents); err != nil || snapshotEvents != 2 {
		t.Fatalf("expected two committed checkpoint events, got %d (%v)", snapshotEvents, err)
	}
	nativeHeartbeat := HeartbeatInput{LeaseInput: nativeCheckpoint.LeaseInput, RequestID: "target-heartbeat",
		PresenceInput: PresenceInput{Machine: "live-fixture"}, Progress: "Progress in PostgreSQL"}
	failedHeartbeat := nativeHeartbeat
	failedHeartbeat.RequestID, failedHeartbeat.Machine = "faulted-heartbeat", "must-not-commit"
	failedHeartbeat.Progress = "A rolled-back progress report"
	if _, err := runtime.heartbeat(ctx, nativeWorker, heartbeatRuleInput{HeartbeatInput: failedHeartbeat}); err == nil {
		t.Fatal("injected heartbeat receipt failure unexpectedly succeeded")
	}
	currentHeartbeat, err := runtime.getTask(ctx, pgOwner, checkpoint.Project, checkpoint.TaskID)
	assertCutoverHeartbeat(t, currentHeartbeat, secondCheckpoint, err)
	var machine string
	if err := db.QueryRow(ctx, `SELECT machine FROM mantis.agent_presence WHERE tenant_id=$1 AND agent_id=$2`, tenant, nativeWorker.ID).
		Scan(&machine); err != nil || machine != "" {
		t.Fatalf("failed heartbeat changed presence: %q (%v)", machine, err)
	}
	secondHeartbeat, err := runtime.heartbeat(ctx, nativeWorker, heartbeatRuleInput{HeartbeatInput: nativeHeartbeat})
	if err != nil || len(secondHeartbeat.Notes) == 0 || secondHeartbeat.Notes[len(secondHeartbeat.Notes)-1].Body != nativeHeartbeat.Progress {
		t.Fatalf("native heartbeat did not add progress: %v", err)
	}
	beat, err = runtime.heartbeat(ctx, nativeWorker, heartbeatRuleInput{HeartbeatInput: nativeHeartbeat})
	assertCutoverHeartbeat(t, beat.TaskDetail, secondHeartbeat.TaskDetail, err)
	if _, err := runtime.releaseTask(ctx, nativeWorker, cutoverRelease(claimed, "target-checkpoint-release")); err != nil {
		t.Fatal(err)
	}
	faultedSubmission := nativeSubmission
	faultedSubmission.RequestID = "faulted-submission"
	if _, err := runtime.BeginRegistration(ctx, faultedSubmission); err == nil {
		t.Fatal("injected submission receipt failure unexpectedly succeeded")
	}
	beforeSubmission, err := runtime.ListRegistrations(ctx, pgOwner, "demo")
	if err != nil || len(beforeSubmission) != 1 || beforeSubmission[0].ID != sourceRegistration.ID {
		t.Fatalf("failing the receipt created another applicant: %v", err)
	}
	nativeRegistration := raceCutoverRegistrationSubmissions(t, runtime, nativeSubmission)
	if _, err := runtime.DecideRegistration(ctx, pgOwner, "demo", nativeRegistration.ID,
		RegistrationDecision{Decision: "approve", RequestID: "faulted-registration"}); err == nil {
		t.Fatal("injected registration receipt failure unexpectedly succeeded")
	}
	inbox, err := runtime.ListRegistrations(ctx, pgOwner, "demo")
	if err != nil || len(inbox) != 2 || inbox[0].ID != nativeRegistration.ID || inbox[0].State != "pending" ||
		inbox[1].ID != sourceRegistration.ID || inbox[1].State != "claimed" {
		t.Fatalf("registration replay or rollback changed live states: %v", err)
	}
	var approvalEvents int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id='demo' AND kind='registration_approved'`, tenant).
		Scan(&approvalEvents); err != nil || approvalEvents != 1 {
		t.Fatalf("expected one approved registration event, got %d (%v)", approvalEvents, err)
	}
	claimSubmission := cutoverRegistrationSubmission(t, runtime, pgOwner, "native-claim-submission")
	claimRegistration, err := runtime.BeginRegistration(ctx, claimSubmission)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.DecideRegistration(ctx, pgOwner, "demo", claimRegistration.ID, RegistrationDecision{Decision: "approve"}); err != nil {
		t.Fatal(err)
	}
	faultedClaim := ClaimRegistrationInput{RegistrationReference: claimRegistration, Proof: claimSubmission.Proof, RequestID: "faulted-claim"}
	if result, err := runtime.ClaimRegistration(ctx, faultedClaim); err == nil || result.Token != "" {
		t.Fatal("injected registration claim receipt failure returned a credential")
	}
	var unclaimed bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.agent_registrations
		WHERE tenant_id=$1 AND project_id='demo' AND registration_id=$2 AND state='approved')
		AND NOT EXISTS (SELECT 1 FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id='demo' AND kind='registration_claimed' AND actor=$2)
		AND NOT EXISTS (SELECT 1 FROM mantis.agents WHERE tenant_id=$1 AND id=$2)`, tenant, claimRegistration.ID).
		Scan(&unclaimed); err != nil || !unclaimed {
		t.Fatalf("failed claim did not roll back the agent, registration and event: %v", err)
	}
	nativeClaim := faultedClaim
	nativeClaim.RequestID = "native-registration-claim"
	nativeCredential, err := runtime.ClaimRegistration(ctx, nativeClaim)
	if err != nil || nativeCredential.Token == "" {
		t.Fatalf("native registration claim failed: %v", err)
	}
	replayedClaim, err = runtime.ClaimRegistration(ctx, nativeClaim)
	assertCutoverClaim(t, replayedClaim, nativeCredential, err)
	nativeInvite, err := runtime.CreateEnrollment(ctx, pgOwner, directDraft)
	if err != nil {
		t.Fatal(err)
	}
	nativeDirect := EnrollInput{Code: nativeInvite.Code, Name: "PostgreSQL workstation", Proof: strings.Repeat("b2", 32), RequestID: "faulted-direct-enrollment"}
	if got, err := runtime.Enroll(ctx, nativeDirect); err == nil || got.Token != "" {
		t.Fatal("direct enrollment exposed a credential after its receipt was rejected")
	}
	var inviteRolledBack bool
	if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.agent_enrollments WHERE tenant_id=$1 AND code_hash=$2 AND used_at IS NULL)
		AND NOT EXISTS(SELECT 1 FROM mantis.agents WHERE tenant_id=$1 AND name=$3)
		AND (SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$4 AND kind='agent_enrolled')=1`,
		tenant, hash(nativeInvite.Code), nativeDirect.Name, directProject).Scan(&inviteRolledBack); err != nil || !inviteRolledBack {
		t.Fatalf("failed direct enrollment consumed the invitation or wrote an Agent or event: %v", err)
	}
	nativeDirect.RequestID = "native-direct-enrollment"
	nativeEnrolled, err := runtime.Enroll(ctx, nativeDirect)
	if err != nil || nativeEnrolled.Token == "" {
		t.Fatalf("PostgreSQL direct enrollment failed: %v", err)
	}
	nativeRenew := RenewCredentialInput{LifetimeSeconds: renewalSeconds, RequestID: "faulted-renewal"}
	if _, err := runtime.renewRuntimeCredential(ctx, pgOwner, nativeClaim.ID, nativeRenew); err == nil {
		t.Fatal("injected renewal receipt failure unexpectedly succeeded")
	}
	var expiryAfterFault time.Time
	var renewalEvents int
	if err := db.QueryRow(ctx, `SELECT expires_at,(SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id='demo' AND kind='agent_credential_renewed' AND actor=$2)
		FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2 AND generation=1`, tenant, nativeClaim.ID).
		Scan(&expiryAfterFault, &renewalEvents); err != nil || !expiryAfterFault.Equal(nativeCredential.Expires) || renewalEvents != 0 {
		t.Fatalf("failed renewal changed the token expiry or wrote an event: events=%d (%v)", renewalEvents, err)
	}
	nativeRenew.RequestID = "native-credential-renewal"
	nativeRenewed, err := runtime.renewRuntimeCredential(ctx, pgOwner, nativeClaim.ID, nativeRenew)
	if err != nil || !nativeRenewed.Expires.After(nativeCredential.Expires) {
		t.Fatalf("native PostgreSQL renewal failed: %v", err)
	}
	replayedRenewal, err = runtime.renewRuntimeCredential(ctx, pgOwner, nativeClaim.ID, nativeRenew)
	assertCutoverRenewal(t, replayedRenewal, nativeRenewed, err)
	nativeRotationAgent, err := runtime.createAgent(ctx, pgOwner, rotationDraft)
	if err != nil {
		t.Fatal(err)
	}
	nativeRotation := sourceRotation
	nativeRotation.RequestID = "faulted-rotation"
	if got, err := runtime.rotateRuntimeCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeRotation); err == nil || got.Token != "" {
		t.Fatal("injected rotation receipt failure returned a token")
	}
	var rotationUnchanged bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2 AND generation=1 AND expires_at=$3 AND revoked_at IS NULL)
		AND NOT EXISTS (SELECT 1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2 AND generation>1)
		AND NOT EXISTS (SELECT 1 FROM mantis.project_events WHERE tenant_id=$1 AND project_id='demo' AND kind='agent_credential_rotated' AND actor=$2)`,
		tenant, nativeRotationAgent.ID, nativeRotationAgent.Expires).Scan(&rotationUnchanged); err != nil || !rotationUnchanged {
		t.Fatalf("failed rotation changed the credential generations or event stream: %v", err)
	}
	nativeRotation.RequestID = "native-credential-rotation"
	nativeRotated, err := runtime.rotateRuntimeCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeRotation)
	if err != nil || nativeRotated.Token == "" || nativeRotated.Generation != 2 {
		t.Fatalf("native PostgreSQL credential rotation failed: %v", err)
	}
	replayedRotation, err = runtime.rotateRuntimeCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeRotation)
	assertCutoverRotation(t, replayedRotation, nativeRotated, err)
	nativeIssue := IssueCredentialInput{Label: "Native independent token", LifetimeSeconds: 3600, RequestID: "faulted-issuance"}
	if got, err := runtime.IssueCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeIssue); err == nil || got.Token != "" {
		t.Fatal("injected issuance receipt failure returned a token")
	}
	var issuanceRolledBack bool
	if err := db.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2 AND independent)
		AND NOT EXISTS (SELECT 1 FROM mantis.project_events WHERE tenant_id=$1 AND kind='agent_credential_issued' AND actor=$2)`,
		tenant, nativeRotationAgent.ID).Scan(&issuanceRolledBack); err != nil || !issuanceRolledBack {
		t.Fatalf("failed issuance left a credential or project event: %v", err)
	}
	nativeIssue.RequestID = "native-credential-issuance"
	nativeIssued, err := runtime.IssueCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeIssue)
	if err != nil || nativeIssued.Token == "" || nativeIssued.Generation != nativeRotated.Generation+1 {
		t.Fatalf("native PostgreSQL issuance failed: %v", err)
	}
	replayedIssue, err = runtime.IssueCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeIssue)
	assertCutoverIssuance(t, replayedIssue, nativeIssued, err)
	nativeRevoked, err := runtime.IssueCredential(ctx, pgOwner, nativeRotationAgent.ID, IssueCredentialInput{Label: "Target obsolete token"})
	if err != nil {
		t.Fatal(err)
	}
	const nativeRevoke = "faulted-revocation"
	if err := runtime.revokeCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeRevoked.TokenID, nativeRevoke); err == nil {
		t.Fatal("faulted PostgreSQL receipt did not roll back revocation")
	}
	if _, err := runtime.authenticate(ctx, nativeRevoked.Token); err != nil {
		t.Fatalf("faulted PostgreSQL revocation disabled the credential: %v", err)
	}
	var revokedEvents int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND kind='agent_credential_revoked' AND actor=$2`,
		tenant, nativeRotationAgent.ID).Scan(&revokedEvents); err != nil || revokedEvents != 0 {
		t.Fatalf("faulted PostgreSQL revocation published %d events: %v", revokedEvents, err)
	}
	nativeLink := RepositoryInput{Project: "demo", Remote: "https://fixture.invalid/team/target.git", RequestID: "faulted-repository-link"}
	if _, err := runtime.linkRepository(ctx, pgOwner, nativeLink); err == nil {
		t.Fatal("a rejected receipt committed the repository link")
	}
	var bindingCount, linkEvents int
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM mantis.repository_bindings WHERE tenant_id=$1 AND project_id='demo'),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND kind='repository_linked')`, tenant).Scan(&bindingCount, &linkEvents); err != nil ||
		bindingCount != 1 || linkEvents != 1 {
		t.Fatalf("faulted repository link left a binding or event: bindings=%d events=%d (%v)", bindingCount, linkEvents, err)
	}
	nativeGrant := storage.ProjectGrantCommand{AgentID: sourceGrant.AgentID, RequestID: "faulted-project-grant",
		ExpectedVersion: granted.Version, Grant: storage.AgentProjectGrant{Project: secondaryProject}}
	if _, err := runtime.putProjectGrant(ctx, pgOwner, nativeGrant); err == nil {
		t.Fatal("a rejected receipt committed project revocation")
	}
	var grantEnabled bool
	var grantEvents int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT enabled FROM mantis.project_grants WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind='agent_project_grant_revoked')`,
		tenant, secondaryProject, sourceGrant.AgentID).Scan(&grantEnabled, &grantEvents); err != nil || !grantEnabled || grantEvents != 0 {
		t.Fatalf("faulted project revocation changed the grant or emitted an event: %t, %d (%v)", grantEnabled, grantEvents, err)
	}
	nativeCreation := AgentInput{Project: secondaryProject, Name: "PostgreSQL native Agent", RequestID: "faulted-agent-creation"}
	if result, err := runtime.createAgent(ctx, pgOwner, nativeCreation); err == nil || result.Token != "" {
		t.Fatal("a rejected receipt committed Agent creation or returned a credential")
	}
	var partialAgents, creationEvents int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.agents WHERE tenant_id=$1 AND name=$2),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$3 AND kind='agent_created')`,
		tenant, nativeCreation.Name, secondaryProject).Scan(&partialAgents, &creationEvents); err != nil || partialAgents != 0 || creationEvents != 1 {
		t.Fatalf("faulted creation published partial identity or audit: %d, %d (%v)", partialAgents, creationEvents, err)
	}
	nativeChecklist := ImportInput{Project: secondaryProject, Change: "native-checklist", RequestID: "faulted-checklist-import",
		Entries: []ImportEntry{{Key: "1.1", Title: "Native checklist", Fingerprint: hash("Native checklist")},
			{Key: "1.2", Title: "Dependent checklist task", Fingerprint: hash("Dependent checklist task"), Dependencies: []string{"1.1"}}}}
	if got, err := runtime.importPlan(ctx, pgOwner, nativeChecklist); err == nil || got != nil {
		t.Fatal("a rejected checklist receipt header committed a partial import")
	}
	var taskRows, planRows, receiptRows, checklistEvents int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3),
		(SELECT count(*) FROM mantis.plans WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3),
		(SELECT count(*) FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2 AND request_id=$4),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind='plan_imported')`,
		tenant, secondaryProject, nativeChecklist.Change, nativeChecklist.RequestID).
		Scan(&taskRows, &planRows, &receiptRows, &checklistEvents); err != nil || taskRows != 0 || planRows != 0 || receiptRows != 0 || checklistEvents != 1 {
		t.Fatalf("failed checklist publication left partial state: tasks=%d plans=%d receipt rows=%d events=%d (%v)", taskRows, planRows, receiptRows, checklistEvents, err)
	}
	nativeProject := Project{ID: "native-provisioning", UnblockOn: "done", RequestID: "faulted-project-creation"}
	if _, err := runtime.createProject(ctx, pgOwner, nativeProject); err == nil {
		t.Fatal("a rejected receipt committed the project")
	}
	nativeEnrollment := AgentInput{Project: secondaryProject, Scope: "write", RequestID: "faulted-enrollment-issuance"}
	if result, err := runtime.CreateEnrollment(ctx, pgOwner, nativeEnrollment); err == nil || result.Code != "" {
		t.Fatal("a rejected receipt committed or disclosed the invitation")
	}
	var partialProjects, partialGrants, partialEnrollments, provisioningEvents int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.projects WHERE tenant_id=$1 AND id=$2),
		(SELECT count(*) FROM mantis.project_grants WHERE tenant_id=$1 AND project_id=$2),
		(SELECT count(*) FROM mantis.agent_enrollments WHERE tenant_id=$1 AND project_id=$3),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id IN ($2,$3) AND kind IN ('project_created','enrollment_issued'))`,
		tenant, nativeProject.ID, secondaryProject).Scan(&partialProjects, &partialGrants, &partialEnrollments, &provisioningEvents); err != nil ||
		partialProjects != 0 || partialGrants != 0 || partialEnrollments != 1 || provisioningEvents != 2 {
		t.Fatalf("failed provisioning left state or events: projects=%d grants=%d enrollments=%d events=%d (%v)",
			partialProjects, partialGrants, partialEnrollments, provisioningEvents, err)
	}
	disabledNative, err := runtime.createAgent(ctx, pgOwner, AgentInput{Project: secondaryProject, Name: "Disabled PostgreSQL Agent"})
	if err != nil {
		t.Fatal(err)
	}
	const nativeDeactivation = "faulted-agent-deactivation"
	if err := runtime.revokeAgent(ctx, pgOwner, disabledNative.ID, nativeDeactivation); err == nil {
		t.Fatal("a rejected receipt committed Agent deactivation")
	}
	if _, err := runtime.authenticate(ctx, disabledNative.Token); err != nil {
		t.Fatalf("faulted deactivation invalidated the Agent credential: %v", err)
	}
	var failedDeactivationEvents int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND actor=$2 AND kind='agent_revoked'`,
		tenant, disabledNative.ID).Scan(&failedDeactivationEvents); err != nil || failedDeactivationEvents != 0 {
		t.Fatalf("faulted deactivation left an audit event: %d (%v)", failedDeactivationEvents, err)
	}
	nativeVars := ProjectRuleVariablesInput{Project: secondaryProject, Name: "PostgreSQL variables",
		Variables: map[string]any{"suite": "postgres"}, ExpectedRevision: &sourceVarsResult.Revision, RequestID: "faulted-rule-variables"}
	nativeBindingEdit := RuleSetBinding{Project: secondaryProject, RuleSet: ruleSlug, Priority: 7,
		Expected: &RuleSetBindingExpectation{Exists: true, Priority: sourceBindingResult.Priority}, RequestID: "faulted-rule-binding"}
	if _, err := runtime.setProjectRuleVariables(ctx, pgOwner, nativeVars); err == nil {
		t.Fatal("a failed receipt committed project variables")
	}
	if _, err := runtime.bindRuleSet(ctx, pgOwner, nativeBindingEdit); err == nil {
		t.Fatal("a failed receipt committed the changed project binding")
	}
	nativeRuleGrant := sourceRuleGrant
	nativeRuleGrant.ExpectedVersion, nativeRuleGrant.RequestID = &originalRuleGrant.Version, "faulted-rule-grant"
	if _, err := runtime.putRuleGrant(ctx, pgOwner, nativeRuleGrant); err == nil {
		t.Fatal("a failed receipt committed the rule grant")
	}
	nativeOverride := sourceOverride
	nativeOverride.ExpectedVersion, nativeOverride.RequestID = &originalOverride.Version, "faulted-rule-override"
	nativeOverride.Body = "PostgreSQL delegated override."
	if _, err := runtime.putProjectRuleOverride(restContext, pgEditor, nativeOverride); err == nil {
		t.Fatal("a failed receipt committed the rule override")
	}
	currentGrants, err := runtime.listRuleGrants(ctx, pgOwner, sourceRuleGrant.RuleGrantActor)
	if err != nil || len(currentGrants) != 1 || currentGrants[0] != originalRuleGrant {
		t.Fatalf("a failed receipt changed the rule grant: %+v (%v)", currentGrants, err)
	}
	var revision, priority, ruleEvents int
	var ruleGrantEvents, overrideVersion int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT rule_variables_revision FROM mantis.projects WHERE tenant_id=$1 AND id=$2),
		(SELECT priority FROM mantis.project_rule_sets WHERE tenant_id=$1 AND project_id=$2 AND slug=$3),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind='project.rules_changed'),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind='rule.grant_changed'),
		(SELECT version FROM mantis.project_rule_overrides WHERE tenant_id=$1 AND project_id=$2 AND logical_path=$4)`,
		tenant, secondaryProject, ruleSlug, sourceOverride.LogicalPath).Scan(&revision, &priority, &ruleEvents, &ruleGrantEvents, &overrideVersion); err != nil ||
		revision != sourceVarsResult.Revision || priority != sourceBindingResult.Priority || ruleEvents != 3 ||
		ruleGrantEvents != 1 || overrideVersion != originalOverride.Version {
		t.Fatalf("failed rule writes changed configuration or audit: revision=%d priority=%d events=%d grants=%d override=%d (%v)",
			revision, priority, ruleEvents, ruleGrantEvents, overrideVersion, err)
	}
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.command_receipts DROP CONSTRAINT test_fail_note_receipt`); err != nil {
		t.Fatal(err)
	}
	nativeFollow, err := runtime.bindLegacyRule(ctx, pgOwner, nativeLegacyFollow)
	if err != nil || nativeFollow.Version != nil {
		t.Fatalf("failed legacy binding could not be retried after rollback: %+v (%v)", nativeFollow, err)
	}
	if err := runtime.revokeAgent(ctx, pgOwner, disabledNative.ID, nativeDeactivation); err != nil {
		t.Fatal(err)
	}
	nativeReplacement, err := runtime.rotateRuntimeCredential(ctx, pgOwner, disabledNative.ID, RotateCredentialInput{})
	if err != nil {
		t.Fatal(err)
	}
	nativeVarsResult, err := runtime.setProjectRuleVariables(ctx, pgOwner, nativeVars)
	if err != nil {
		t.Fatal(err)
	}
	nativeBindingResult, err := runtime.bindRuleSet(ctx, pgOwner, nativeBindingEdit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE SEQUENCE mantis.fixture_rule_grant_receipt_attempt;
		CREATE FUNCTION mantis.fixture_retry_rule_grant_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.request_id='faulted-rule-grant' AND nextval('mantis.fixture_rule_grant_receipt_attempt')=1 THEN
				RAISE EXCEPTION 'Retry the first rule grant transaction' USING ERRCODE='40001';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER fixture_retry_rule_grant BEFORE INSERT ON mantis.command_receipts
		FOR EACH ROW EXECUTE FUNCTION mantis.fixture_retry_rule_grant_receipt()`); err != nil {
		t.Fatal(err)
	}
	nativeRuleGrantResult, err := runtime.putRuleGrant(ctx, pgOwner, nativeRuleGrant)
	if err != nil || !nativeRuleGrantResult.Enabled || nativeRuleGrantResult.Version != originalRuleGrant.Version+1 {
		t.Fatalf("PostgreSQL rule grant did not recover the faulted write: %v", err)
	}
	var grantAttempts int
	if err := db.QueryRow(ctx, `SELECT last_value FROM mantis.fixture_rule_grant_receipt_attempt`).Scan(&grantAttempts); err != nil || grantAttempts != 2 {
		t.Fatalf("expected a rejected attempt and one retry: %d (%v)", grantAttempts, err)
	}
	if _, err := db.Exec(ctx, `DROP TRIGGER fixture_retry_rule_grant ON mantis.command_receipts;
		DROP FUNCTION mantis.fixture_retry_rule_grant_receipt();
		DROP SEQUENCE mantis.fixture_rule_grant_receipt_attempt`); err != nil {
		t.Fatal(err)
	}
	nativeOverrideResult, err := runtime.putProjectRuleOverride(restContext, pgEditor, nativeOverride)
	if err != nil || nativeOverrideResult.Version != originalOverride.Version+1 {
		t.Fatalf("PostgreSQL rule override did not recover the faulted write: %v", err)
	}
	nativeProjectResult, err := runtime.createProject(ctx, pgOwner, nativeProject)
	if err != nil {
		t.Fatal(err)
	}
	nativeEnrollmentResult, err := runtime.CreateEnrollment(ctx, pgOwner, nativeEnrollment)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.revokeCredential(ctx, pgOwner, nativeRotationAgent.ID, nativeRevoked.TokenID, nativeRevoke); err != nil {
		t.Fatal(err)
	}
	nativeBinding, err := runtime.linkRepository(ctx, pgOwner, nativeLink)
	if err != nil {
		t.Fatal(err)
	}
	nativeRevocation, err := runtime.putProjectGrant(ctx, pgOwner, nativeGrant)
	if err != nil || nativeRevocation.Enabled || nativeRevocation.Version != granted.Version+1 {
		t.Fatalf("PostgreSQL grant revocation failed: %+v (%v)", nativeRevocation, err)
	}
	nativeCreated, err := runtime.createAgent(ctx, pgOwner, nativeCreation)
	if err != nil || nativeCreated.Token == "" {
		t.Fatalf("PostgreSQL native Agent creation failed: %v", err)
	}
	nativeChecklistTasks, err := runtime.importPlan(ctx, pgOwner, nativeChecklist)
	if err != nil || len(nativeChecklistTasks) != 2 {
		t.Fatalf("PostgreSQL native checklist import failed: %v", err)
	}
	nativeDecision := RegistrationDecision{Decision: "reject", RequestID: "target-registration"}
	rejected, err := runtime.DecideRegistration(ctx, pgOwner, "demo", nativeRegistration.ID, nativeDecision)
	if err != nil || rejected.State != "rejected" {
		t.Fatalf("native rejection failed: %v", err)
	}
	replayedDecision, err = runtime.DecideRegistration(ctx, pgOwner, "demo", nativeRegistration.ID, nativeDecision)
	assertRegistrationReceipt(t, replayedDecision, rejected, err)
	var noteEvents, notes int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id='demo' AND kind='task_note_added'),
		(SELECT count(*) FROM mantis.task_note_timeline WHERE tenant_id=$1 AND project_id='demo')`,
		tenant).Scan(&noteEvents, &notes); err != nil || noteEvents != 2 || notes != 2 {
		t.Fatalf("expected two committed notes and events, got %d notes and %d events (%v)", notes, noteEvents, err)
	}

	nativeTerminal := seedNativePostgresTerminal(t, runtime, schema, db, pgOwner, tenant, sourceTerminal)
	back, err := schema.ChangeReturnCutover(ctx, tenant, stage.TargetID, "back-to-sqlite", stage.Source.Epoch, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("SQLite return stage commit reconciliation", func(t *testing.T) {
		verifySQLiteReturnStageCommit(t, schema, *back.PostgresReturn, keys)
	})
	t.Run("SQLite return publication requires durable parent directory", func(t *testing.T) {
		verifySQLiteReturnPublicationDurability(t, schema, *back.PostgresReturn, keys)
	})
	destination := filepath.Join(directory, "returned")
	returned, err := StagePostgresReturn(ctx, schema, tenant, stage.TargetID, back.PostgresReturn.CutoverID,
		back.PostgresReturn.Epoch, destination, keys)
	if err != nil {
		t.Fatal(err)
	}
	if returned.Copied["runner_terminal_receipts"] != 3 {
		t.Fatalf("expected both original SQLite receipts and the native PostgreSQL receipt in the return: %v", returned.Copied)
	}
	if returned.Copied["identity_presence_receipts"] != 2 {
		t.Fatalf("expected original and native presence receipts in the return: %v", returned.Copied["identity_presence_receipts"])
	}
	path := filepath.Join(destination, snapshotDatabase)
	t.Run("SQLite return seal releases only the local lock", func(t *testing.T) {
		verifySQLiteReturnSealLocalLock(t, schema, returned, path, ownerToken, keys)
	})
	if _, err := SealPostgresReturn(ctx, schema, returned.PostgresReturn, path, ownerToken, keys); err != nil {
		t.Fatal(err)
	}
	t.Run("SQLite return activation commit reconciliation", func(t *testing.T) {
		verifySQLiteReturnActivationCommit(t, schema, returned, path, ownerToken, keys)
	})
	if _, err := ActivatePostgresReturn(ctx, schema, returned.PostgresReturn, path, ownerToken, keys); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(path, Options{ContentKeyFile: keys})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	verifyReturnedRunnerTerminalCutover(t, restored, sourceTerminal)
	verifyReturnedRunnerTerminalCutover(t, restored, legacyTerminal)
	returnedEmptyWorker, err := restored.Authenticate(ctx, sourceTerminal.worker, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := restored.ReserveKeyedDispatch(ctx, returnedEmptyWorker, emptySelection); err != nil || got != nil {
		t.Fatalf("returned SQLite empty reservation started new work: %+v (%v)", got, err)
	}
	t.Log("Empty Runner selection survived the SQLite and PostgreSQL authority roundtrip")
	t.Log("The unmanaged SQLite Runner terminal receipt survived PostgreSQL and the return to SQLite")
	verifyReturnedRunnerTerminalCutover(t, restored, nativeTerminal)
	t.Log("SQLite and PostgreSQL preserved the original Runner responses and evidence, including release_pending before the Owner released the native dispatch")
	restoredOwner, err := restored.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	returnedPresenceActor, err := restored.Authenticate(ctx, presenceAgent.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		input IdentityInput
		want  *storage.IdentityPresenceReceipt
	}{{firstPresence, sourcePresence.PresenceReceipt}, {nativePresenceInput, nativePresence.PresenceReceipt}} {
		actual, err := restored.reportIdentityInput(ctx, returnedPresenceActor, item.input)
		if err != nil || !reflect.DeepEqual(actual.PresenceReceipt, item.want) {
			t.Fatalf("returned SQLite changed a presence receipt: %v", err)
		}
	}
	var restoredMachine, restoredModel string
	if err := restored.db.QueryRowContext(ctx, `SELECT machine,model FROM agents WHERE id=?`, presenceAgent.ID).Scan(&restoredMachine, &restoredModel); err != nil ||
		restoredMachine != nativePresenceInput.Machine || restoredModel != nativePresenceInput.Model {
		t.Fatalf("replaying original presence changed the latest metadata: %s %s (%v)", restoredMachine, restoredModel, err)
	}
	t.Log("Both presence receipts survived the SQLite and PostgreSQL round trip while preserving the latest metadata")
	for _, fixture := range []planControlCutoverFixture{sourcePlanControl, nativePlanControl} {
		stage, err := restored.StartPlanStage(ctx, restoredOwner, fixture.start)
		if err != nil || stage != fixture.stage {
			t.Fatalf("returned SQLite changed a plan stage receipt: %+v (%v)", stage, err)
		}
		if replay, err := restored.PreviewPlanBundle(ctx, restoredOwner, fixture.inline); err != nil || !reflect.DeepEqual(replay, fixture.preview) {
			t.Fatalf("returned SQLite changed the original inline preview: %+v (%v)", replay, err)
		}
		if _, err := restored.ReviewPlanImportConflict(ctx, restoredOwner, fixture.review); err != nil {
			t.Fatal(err)
		}
		pending, err := restored.PlanImportConflicts(ctx, restoredOwner, fixture.review.PlanImportHistoryInput)
		if err != nil || len(pending) != 1 || pending[0].ID != fixture.review.ID {
			t.Fatalf("returned SQLite hid a recurring conflict: %+v (%v)", pending, err)
		}
	}
	t.Log("The original inline previews were recovered after the plan advanced and across the SQLite and PostgreSQL round trip")
	for _, pair := range []struct {
		input    GraphBuildInput
		original GraphBuild
		failure  GraphBuildFailure
		failed   GraphBuild
	}{{sourceGraph, sourceBuild, sourceFailure, sourceFailedBuild}, {pgGraph, pgBuild, pgFailure, pgFailedBuild}} {
		if prior, err := restored.PrepareGraphBuild(ctx, restoredOwner, pair.input); err != nil || prior != pair.original {
			t.Fatalf("returned SQLite changed the graph build receipt: %+v (%v)", prior, err)
		}
		if prior, err := restored.ReportGraphBuildFailure(ctx, restoredOwner, graphRepo, pair.original.ID, pair.failure); err != nil || prior != pair.failed {
			t.Fatalf("returned SQLite changed the graph failure receipt: %+v (%v)", prior, err)
		}
	}
	latest := pgGraph
	latest.RequestID = ""
	if current, err := restored.PrepareGraphBuild(ctx, restoredOwner, latest); err != nil || current != pgReplacement {
		t.Fatalf("historical graph receipts replaced the current graph target: %+v (%v)", current, err)
	}
	for _, pair := range []struct{ input, expected DispatchBinding }{{sourceRunner, sourceRunnerResult}, {nativeRunner, nativeRunnerResult}} {
		if prior, err := restored.PutDispatchBinding(ctx, restoredOwner, pair.input); err != nil || prior != pair.expected {
			t.Fatalf("returned SQLite changed the Runner binding receipt: %+v (%v)", prior, err)
		}
	}
	for _, pair := range []struct{ input, expected AutoDispatchPolicy }{{sourceAuto, sourceAutoResult}, {nativeAuto, nativeAutoResult}} {
		if prior, err := restored.PutAutoDispatchPolicy(ctx, restoredOwner, pair.input); err != nil || prior != pair.expected {
			t.Fatalf("returned SQLite changed the automatic policy receipt: %+v (%v)", prior, err)
		}
	}
	if policy, err := restored.AutoDispatchPolicy(ctx, restoredOwner, "demo"); err != nil || policy.Enabled || policy.BindingVersion != nativeRunnerResult.Version {
		t.Fatalf("SQLite did not preserve the current disabled policy: %+v (%v)", policy, err)
	}
	for _, pair := range []struct{ input, expected Project }{{sourceProject, sourceProjectResult}, {nativeProject, nativeProjectResult}} {
		if original, err := restored.CreateProject(ctx, restoredOwner, pair.input); err != nil || original != pair.expected {
			t.Fatalf("returned SQLite changed a provisioning project: %v", err)
		}
	}
	recoveredEnrollment, err = restored.CreateApprovalEnrollment(ctx, restoredOwner, sourceEnrollment)
	assertEnrollmentReceipt(t, recoveredEnrollment, sourceEnrollmentResult, err)
	recoveredEnrollment, err = restored.CreateEnrollment(ctx, restoredOwner, nativeEnrollment)
	assertEnrollmentReceipt(t, recoveredEnrollment, nativeEnrollmentResult, err)
	for _, pair := range []struct {
		input ProjectRuleVariablesInput
		want  ProjectRuleVariables
	}{{sourceVars, sourceVarsResult}, {nativeVars, nativeVarsResult}} {
		got, err := restored.SetProjectRuleVariables(ctx, restoredOwner, pair.input)
		if err != nil || !reflect.DeepEqual(got, pair.want) {
			t.Fatalf("returned SQLite changed a variables receipt: %+v, %v", got, err)
		}
	}
	for _, pair := range []struct{ input, want RuleSetBinding }{{sourceBindingEdit, sourceBindingResult}, {nativeBindingEdit, nativeBindingResult}} {
		got, err := restored.BindRuleSet(ctx, restoredOwner, pair.input)
		if err != nil || !reflect.DeepEqual(got, pair.want) {
			t.Fatalf("returned SQLite changed a binding receipt: %+v, %v", got, err)
		}
	}
	for _, pair := range []struct {
		input RuleSetInput
		want  RuleSet
	}{{sourceRuleSet, sourceRuleSetResult}, {nativeRuleSet, nativeRuleSetResult}} {
		if replay, err := restored.CreateRuleSet(ctx, restoredOwner, pair.input); err != nil || !reflect.DeepEqual(replay, pair.want) {
			t.Fatalf("returned SQLite changed a rule set creation receipt: %+v (%v)", replay, err)
		}
	}
	for _, pair := range []struct {
		input RuleFileInput
		want  RuleFileVersion
	}{{sourceRuleDraft, sourceDraftResult}, {nativeRuleDraft, nativeRuleDraftResult}} {
		if replay, err := restored.PutRuleFile(ctx, restoredOwner, pair.input); err != nil || !reflect.DeepEqual(replay, pair.want) {
			t.Fatalf("returned SQLite changed a draft receipt: %+v (%v)", replay, err)
		}
	}
	for _, pair := range []struct {
		input RuleInput
		want  Rule
	}{{sourceLegacyPublish, sourceLegacy}, {nativeLegacyPublish, nativeLegacy}} {
		if replay, err := restored.PublishRule(ctx, restoredOwner, pair.input); err != nil || !reflect.DeepEqual(replay, pair.want) {
			t.Fatalf("returned SQLite changed a legacy publication receipt: %+v (%v)", replay, err)
		}
	}
	for _, pair := range []struct{ input, want RuleBinding }{{sourceLegacyPin, sourcePin}, {nativeLegacyFollow, nativeFollow}} {
		if replay, err := restored.BindRule(ctx, restoredOwner, pair.input); err != nil || !reflect.DeepEqual(replay, pair.want) {
			t.Fatalf("returned SQLite changed a legacy binding receipt: %+v (%v)", replay, err)
		}
	}
	legacyRules, err := restored.Rules(ctx, restoredOwner, RuleQuery{Project: secondaryProject})
	if err != nil || len(legacyRules.Rules) != 1 || legacyRules.Rules[0].Version != nativeLegacy.Version {
		t.Fatalf("historical receipts changed the current legacy rule: %+v (%v)", legacyRules.Rules, err)
	}
	restoredEditor, err := restored.Authenticate(ctx, ruleEditor.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	restoredEditor.accessChannel = accessREST
	for _, pair := range []struct {
		input RuleGrantInput
		want  RuleGrant
	}{{sourceRuleGrant, originalRuleGrant}, {nativeRuleGrant, nativeRuleGrantResult}} {
		if replay, err := restored.PutRuleGrant(ctx, restoredOwner, pair.input); err != nil || replay != pair.want {
			t.Fatalf("returned SQLite changed a rule grant receipt: %+v (%v)", replay, err)
		}
	}
	for _, pair := range []struct {
		input RuleOverrideInput
		want  RuleOverride
	}{{sourceOverride, originalOverride}, {nativeOverride, nativeOverrideResult}} {
		if replay, err := restored.PutProjectRuleOverride(ctx, restoredEditor, pair.input); err != nil || !reflect.DeepEqual(replay, pair.want) {
			t.Fatalf("returned SQLite changed a rule override receipt: %+v (%v)", replay, err)
		}
	}
	currentOverride, err := restored.GetProjectRuleOverride(ctx, restoredEditor,
		RuleOverrideQuery{Project: secondaryProject, LogicalPath: sourceOverride.LogicalPath})
	if err != nil || currentOverride.Version != nativeOverrideResult.Version || currentOverride.Body != nativeOverride.Body {
		t.Fatalf("returned receipt changed the current delegated rule: %+v (%v)", currentOverride, err)
	}
	settings, err := restored.ReadRuleManagement(ctx, restoredOwner, RuleSetScope{Project: secondaryProject})
	if err != nil || len(settings.Bindings) != 1 || settings.Bindings[0].Priority != nativeBindingResult.Priority ||
		settings.Variables == nil || !reflect.DeepEqual(*settings.Variables, nativeVarsResult) {
		t.Fatalf("historical receipts overwrote current rule settings: %+v (%v)", settings, err)
	}
	for _, historical := range []struct{ id, request, original, replacement string }{
		{disabledSource.ID, sourceDeactivation, disabledSource.Token, sourceReplacement.Token},
		{disabledNative.ID, nativeDeactivation, disabledNative.Token, nativeReplacement.Token},
	} {
		if err := restored.revokeAgent(ctx, restoredOwner, historical.id, historical.request); err != nil {
			t.Fatal(err)
		}
		if _, err := restored.Authenticate(ctx, historical.replacement, ownerToken); err != nil {
			t.Fatalf("historical deactivation disabled a replacement after return: %v", err)
		}
		if _, err := restored.Authenticate(ctx, historical.original, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
			t.Fatalf("a credential revoked before return regained access: %v", err)
		}
	}
	if replayed, err := restored.putProjectGrant(ctx, restoredOwner, sourceGrant); err != nil || replayed != granted {
		t.Fatalf("returned SQLite changed the original grant receipt: %+v (%v)", replayed, err)
	}
	replayedCreation, err = restored.CreateReviewer(ctx, restoredOwner, sourceCreation)
	assertCreatedAgentReceipt(t, replayedCreation, sourceCreated, err)
	replayedCreation, err = restored.CreateAgent(ctx, restoredOwner, nativeCreation)
	assertCreatedAgentReceipt(t, replayedCreation, nativeCreated, err)
	checklistReplay, err = restored.Import(ctx, restoredOwner, sourceChecklist)
	assertChecklistReceipt(t, checklistReplay, sourceChecklistTasks, err)
	checklistReplay, err = restored.Import(ctx, restoredOwner, nativeChecklist)
	assertChecklistReceipt(t, checklistReplay, nativeChecklistTasks, err)
	if err := restored.RevokeAgent(ctx, restoredOwner, nativeCreated.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := restored.CreateAgent(ctx, restoredOwner, nativeCreation); PublicFault(err).Code != "CONFLICT" || result.Token != "" {
		t.Fatalf("returned SQLite disclosed a revoked primary token: %v", err)
	}
	if replayed, err := restored.putProjectGrant(ctx, restoredOwner, nativeGrant); err != nil || replayed != nativeRevocation {
		t.Fatalf("returned SQLite changed the PostgreSQL revocation receipt: %+v (%v)", replayed, err)
	}
	grants, err := restored.listProjectGrants(ctx, restoredOwner, sourceGrant.AgentID)
	if err != nil || len(grants) != 2 || grants[1] != nativeRevocation {
		t.Fatalf("replay restored revoked project access after the roundtrip: %+v (%v)", grants, err)
	}
	if got, err := restored.LinkRepository(ctx, restoredOwner, nativeLink); err != nil || got != nativeBinding {
		t.Fatalf("restored SQLite did not recover the native PostgreSQL binding: %v", err)
	}
	nativeLink.Remote = "https://fixture.invalid/team/another.git"
	if _, err := restored.LinkRepository(ctx, restoredOwner, nativeLink); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("restored request accepted a different Git repository: %v", err)
	}
	restoredSubmission, err := restored.BeginRegistration(ctx, sourceSubmission)
	if err != nil || restoredSubmission != sourceRegistration {
		t.Fatalf("returned SQLite lost its original registration reference: %v", err)
	}
	restoredSubmission, err = restored.BeginRegistration(ctx, nativeSubmission)
	if err != nil || restoredSubmission != nativeRegistration {
		t.Fatalf("returned SQLite lost the native PostgreSQL registration reference: %v", err)
	}
	replayedDecision, err = restored.DecideRegistration(ctx, restoredOwner, "demo", sourceRegistration.ID, sourceDecision)
	assertRegistrationReceipt(t, replayedDecision, approved, err)
	replayedDecision, err = restored.DecideRegistration(ctx, restoredOwner, "demo", nativeRegistration.ID, nativeDecision)
	assertRegistrationReceipt(t, replayedDecision, rejected, err)
	replayedClaim, err = restored.ClaimRegistration(ctx, sourceClaim)
	assertCutoverClaim(t, replayedClaim, sourceCredential, err)
	replayedClaim, err = restored.ClaimRegistration(ctx, nativeClaim)
	assertCutoverClaim(t, replayedClaim, nativeCredential, err)
	replayedDirect, err = restored.Enroll(ctx, sourceDirect)
	assertCutoverClaim(t, replayedDirect, sourceEnrolled, err)
	replayedDirect, err = restored.Enroll(ctx, nativeDirect)
	assertCutoverClaim(t, replayedDirect, nativeEnrolled, err)
	t.Log("Direct enrollment receipts survived both directions; PostgreSQL receipt rejection rolled back the invitation, Agent and event")
	replayedRenewal, err = restored.RenewCredentials(ctx, restoredOwner, sourceRegistration.ID, sourceRenew)
	assertCutoverRenewal(t, replayedRenewal, sourceRenewed, err)
	replayedRenewal, err = restored.RenewCredentials(ctx, restoredOwner, nativeClaim.ID, nativeRenew)
	assertCutoverRenewal(t, replayedRenewal, nativeRenewed, err)
	replayedRotation, err = restored.RotateCredentials(ctx, restoredOwner, sourceRotationAgent.ID, sourceRotation)
	assertCutoverRotation(t, replayedRotation, sourceRotated, err)
	replayedRotation, err = restored.RotateCredentials(ctx, restoredOwner, nativeRotationAgent.ID, nativeRotation)
	assertCutoverRotation(t, replayedRotation, nativeRotated, err)
	replayedIssue, err = restored.IssueCredential(ctx, restoredOwner, sourceRotationAgent.ID, sourceIssue)
	assertCutoverIssuance(t, replayedIssue, sourceIssued, err)
	if err := restored.revokeCredential(ctx, restoredOwner, nativeRotationAgent.ID, nativeRevoked.TokenID, nativeRevoke); err != nil {
		t.Fatal(err)
	}
	if err := restored.revokeCredential(ctx, restoredOwner, nativeRotationAgent.ID, nativeRotated.TokenID, nativeRevoke); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("returned SQLite receipt accepted a different credential: %v", err)
	}
	if _, err := restored.Authenticate(ctx, nativeRotated.Token, ownerToken); err != nil {
		t.Fatalf("returned revocation disabled another token: %v", err)
	}
	replayedIssue, err = restored.IssueCredential(ctx, restoredOwner, nativeRotationAgent.ID, nativeIssue)
	assertCutoverIssuance(t, replayedIssue, nativeIssued, err)
	if err := restored.RevokeCredential(ctx, restoredOwner, nativeRotationAgent.ID, nativeIssued.TokenID); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.IssueCredential(ctx, restoredOwner, nativeRotationAgent.ID, nativeIssue); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("returned issuance receipt recovered a revoked token: %v", err)
	}
	if err := restored.RevokeAgent(ctx, restoredOwner, nativeRotationAgent.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.RotateCredentials(ctx, restoredOwner, nativeRotationAgent.ID, nativeRotation); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("returned rotation receipt recovered a revoked token: %v", err)
	}
	if err := restored.RevokeAgent(ctx, restoredOwner, nativeClaim.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := restored.ClaimRegistration(ctx, nativeClaim); PublicFault(err).Code != "CONFLICT" || result.Token != "" {
		t.Fatalf("returned receipt recovered a revoked credential: %v", err)
	}
	inbox, err = restored.ListRegistrations(ctx, restoredOwner, "demo")
	if err != nil || len(inbox) != 3 {
		t.Fatalf("returned registration inbox: %v", err)
	}
	for _, item := range inbox {
		if (item.ID == sourceRegistration.ID && item.State != "claimed") ||
			(item.ID == claimRegistration.ID && item.State != "claimed") ||
			(item.ID == nativeRegistration.ID && item.State != "rejected") {
			t.Fatal("returned registration replay overwrote a current state")
		}
	}
	for _, pair := range []struct {
		input TaskNoteInput
		want  int
	}{{input, 1}, {native, 2}} {
		replay, err := restored.AddTaskNote(ctx, restoredOwner, pair.input)
		if err != nil || len(replay.Notes) != pair.want {
			t.Fatalf("returned receipt %s: %d notes (%v)", pair.input.RequestID, len(replay.Notes), err)
		}
	}
	restoredWorker, err := restored.Authenticate(ctx, workerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	got, err = restored.SaveSnapshot(ctx, restoredWorker, checkpoint)
	assertCutoverCheckpoint(t, got, firstCheckpoint, err)
	restoredNativeWorker, err := restored.Authenticate(ctx, issued.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	assertRetiredPreparation(t, sourceRecovery, func(input PrepareResumeInput) (ResumeCredential, error) {
		return restored.PrepareResume(ctx, restoredWorker, input)
	})
	assertRetiredPreparation(t, nativeRecovery, func(input PrepareResumeInput) (ResumeCredential, error) {
		return restored.PrepareResume(ctx, restoredNativeWorker, input)
	})
	restoredHeartbeat, err := restored.HeartbeatWithProgress(ctx, restoredWorker, sourceHeartbeat)
	assertCutoverHeartbeat(t, restoredHeartbeat, firstHeartbeat, err)
	restoredHeartbeat, err = restored.HeartbeatWithProgress(ctx, restoredNativeWorker, nativeHeartbeat)
	assertCutoverHeartbeat(t, restoredHeartbeat, secondHeartbeat.TaskDetail, err)
	got, err = restored.SaveSnapshot(ctx, restoredNativeWorker, nativeCheckpoint)
	assertCutoverCheckpoint(t, got, secondCheckpoint, err)
	var savedVersions int
	if err := restored.db.QueryRowContext(ctx, `SELECT count(*) FROM task_snapshot_versions WHERE task_id=?`, checkpoint.TaskID).
		Scan(&savedVersions); err != nil || savedVersions != 2 {
		t.Fatalf("expected two stored checkpoint versions after the reverse replay, got %d (%v)", savedVersions, err)
	}
	page, err := restored.Events(ctx, restoredOwner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	noteEvents = 0
	for _, event := range page.Items {
		if event.Kind == "task_note_added" {
			noteEvents++
		}
	}
	if noteEvents != 2 {
		t.Fatalf("returned receipt replay added a note event: %d", noteEvents)
	}
}

func seedCutoverLeaseCommands(t *testing.T, live *Store, owner Actor, ownerToken string) (SnapshotInput, TaskDetail, HeartbeatInput, TaskDetail, string) {
	t.Helper()
	ctx := t.Context()
	const project = "checkpoint-demo"
	if _, err := live.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "checkpoint-task",
		Tasks: []BatchTaskDraft{{Ref: "a", TaskDraft: TaskDraft{Title: "A checkpoint survives handoff"}}}}); err != nil {
		t.Fatal(err)
	}
	issued, err := live.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Checkpoint Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := live.Authenticate(ctx, issued.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := live.ClaimNext(ctx, worker, ClaimInput{Project: project, RequestID: "source-checkpoint-claim"})
	if err != nil || claim == nil {
		t.Fatalf("claiming initial checkpoint task: %v", err)
	}
	in := cutoverSnapshotInput(claim, "SQLite checkpoint", "source-checkpoint")
	if _, err := live.PrepareResume(ctx, worker, PrepareResumeInput{Project: project, TaskID: claim.ID,
		LeaseGeneration: claim.LeaseGeneration, RequestID: "source-recovery-preparation"}); err != nil {
		t.Fatal(err)
	}
	first, err := live.SaveSnapshot(ctx, worker, in)
	if err != nil {
		t.Fatal(err)
	}
	heartbeat := HeartbeatInput{LeaseInput: in.LeaseInput, RequestID: "source-heartbeat", Progress: "Progress in SQLite"}
	receipt, err := live.HeartbeatWithProgress(ctx, worker, heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.ReleaseTask(ctx, worker, cutoverRelease(claim, "source-checkpoint-release")); err != nil {
		t.Fatal(err)
	}
	return in, first, heartbeat, receipt, issued.Token
}

// assertRetiredPreparation verifies that a drained lease retains the request binding without returning its ticket.
func assertRetiredPreparation(t *testing.T, input PrepareResumeInput, prepare func(PrepareResumeInput) (ResumeCredential, error)) {
	t.Helper()
	if ticket, err := prepare(input); PublicFault(err).Code != "LEASE_LOST" || ticket.RecoveryToken != "" {
		t.Fatalf("retired recovery preparation was replayed: %v", err)
	}
	input.LeaseGeneration++
	if ticket, err := prepare(input); PublicFault(err).Code != "CONFLICT" || ticket.RecoveryToken != "" {
		t.Fatalf("migrated recovery preparation forgot its original parameters: %v", err)
	}
}

func cutoverSnapshotInput(claim *Claim, step, request string) SnapshotInput {
	return SnapshotInput{LeaseInput: LeaseInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration},
		Snapshot: Snapshot{NextStep: step}, RequestID: request}
}

func cutoverRelease(claim *Claim, request string) ReleaseTaskInput {
	return ReleaseTaskInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration,
		RequestID: request, Reason: "Drain fixture before switching stores."}
}

func assertCutoverCheckpoint(t *testing.T, got, expected TaskDetail, err error) {
	t.Helper()
	if err != nil || got.Snapshot == nil || expected.Snapshot == nil || got.Snapshot.NextStep != expected.Snapshot.NextStep ||
		got.LeaseUntil == nil || expected.LeaseUntil == nil || !got.LeaseUntil.Equal(*expected.LeaseUntil) ||
		got.LeaseGeneration != expected.LeaseGeneration {
		t.Fatalf("checkpoint receipt did not preserve its response: %v", err)
	}
}

func assertCutoverHeartbeat(t *testing.T, got, expected TaskDetail, err error) {
	t.Helper()
	if err != nil || got.LeaseUntil == nil || expected.LeaseUntil == nil || !got.LeaseUntil.Equal(*expected.LeaseUntil) ||
		got.LeaseGeneration != expected.LeaseGeneration || len(got.Notes) != len(expected.Notes) {
		t.Fatalf("heartbeat receipt did not preserve its response: %v", err)
	}
	for i := range got.Notes {
		if got.Notes[i].Kind != expected.Notes[i].Kind || got.Notes[i].Body != expected.Notes[i].Body {
			t.Fatalf("heartbeat receipt changed the note at index %d", i)
		}
	}
}

func cutoverRegistrationSubmission(t *testing.T, service enrollmentService, owner Actor, requestID string) BeginRegistrationInput {
	t.Helper()
	invite, err := service.CreateApprovalEnrollment(t.Context(), owner, AgentInput{Project: "demo", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	return BeginRegistrationInput{EnrollInput: EnrollInput{Code: invite.Code, Name: "Cutover applicant"},
		Proof: strings.Repeat("b", 64), RequestID: requestID}
}

func raceCutoverRegistrationSubmissions(t *testing.T, runtime *PostgresRuntime, in BeginRegistrationInput) RegistrationReference {
	t.Helper()
	type reply struct {
		ref RegistrationReference
		err error
	}
	start, replies := make(chan struct{}), make(chan reply, 2)
	for range 2 {
		go func() {
			<-start
			ref, err := runtime.BeginRegistration(t.Context(), in)
			replies <- reply{ref: ref, err: err}
		}()
	}
	close(start)
	first, second := <-replies, <-replies
	if first.err != nil || second.err != nil || first.ref.ID == "" || first.ref != second.ref {
		t.Fatalf("concurrent submissions did not share one receipt: %v, %v", first.err, second.err)
	}
	return first.ref
}

func assertCutoverClaim(t *testing.T, got, expected IssuedAgent, err error) {
	t.Helper()
	if err != nil || got.Actor.ID != expected.Actor.ID || got.Token == "" || got.Token != expected.Token || !got.Expires.Equal(expected.Expires) {
		t.Fatalf("registration claim did not recover the original credential and expiry: %v", err)
	}
}

func assertCutoverRenewal(t *testing.T, got, expected AgentCredentialStatus, err error) {
	t.Helper()
	if err != nil || got.ID != expected.ID || got.Token != "" || got.TokenID != expected.TokenID ||
		got.Generation != expected.Generation || !got.Expires.Equal(expected.Expires) {
		t.Fatalf("credential renewal did not recover its original metadata: %v", err)
	}
}

// assertCutoverIssuance checks the old response after the destination becomes writable.
func assertCutoverIssuance(t *testing.T, got, expected AgentCredentialStatus, err error) {
	t.Helper()
	if err != nil || got.Token != expected.Token || got.TokenID != expected.TokenID || got.Generation != expected.Generation ||
		!got.Expires.Equal(expected.Expires) || got.Project != expected.Project || got.Label != expected.Label ||
		got.Channel != expected.Channel || !got.Independent {
		t.Fatalf("issuance receipt did not return the original independent credential: %v", err)
	}
}

func assertCutoverRotation(t *testing.T, got, expected AgentCredentialStatus, err error) {
	t.Helper()
	if err != nil || got.ID != expected.ID || got.Token == "" || got.Token != expected.Token || got.TokenID != expected.TokenID ||
		got.Generation != expected.Generation || !got.Expires.Equal(expected.Expires) || got.PreviousExpiresAt == nil ||
		expected.PreviousExpiresAt == nil || !got.PreviousExpiresAt.Equal(*expected.PreviousExpiresAt) {
		t.Fatalf("credential rotation did not recover its original result: %v", err)
	}
}

func assertRegistrationReceipt(t *testing.T, got, expected AgentRegistration, err error) {
	t.Helper()
	if err != nil || got.ID != expected.ID || got.Project != expected.Project || got.Name != expected.Name ||
		got.Scope != expected.Scope || got.State != expected.State || !got.Created.Equal(expected.Created) ||
		!got.Expires.Equal(expected.Expires) || !got.Updated.Equal(expected.Updated) {
		t.Fatalf("registration receipt did not preserve the original decision: %v", err)
	}
}

func assertCreatedAgentReceipt(t *testing.T, got, want IssuedAgent, err error) {
	t.Helper()
	if err != nil || got.ID != want.ID || got.Token != want.Token || got.Scope != want.Scope ||
		got.Reviewer != want.Reviewer || !got.Expires.Equal(want.Expires) {
		t.Fatalf("cutover changed the original Agent creation response: %v", err)
	}
}

func assertEnrollmentReceipt(t *testing.T, got, want EnrollCode, err error) {
	t.Helper()
	if err != nil || want.Code == "" || got.Code != want.Code || !got.Expires.Equal(want.Expires) {
		t.Fatalf("the original enrollment code and expiry were not recovered: %v", err)
	}
}

func assertChecklistReceipt(t *testing.T, got, want []Task, err error) {
	t.Helper()
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("cutover changed the original checklist import response: %+v (%v)", got, err)
	}
}

func nativeGraphBuildReceipts(t *testing.T, db *pgxpool.Pool, runtime *PostgresRuntime, owner Actor, source GraphBuildInput) (GraphBuildInput, GraphBuild, GraphBuildFailure, GraphBuild, GraphBuild) {
	t.Helper()
	ctx := t.Context()
	input := source
	input.RequestID, input.IndexConfigSHA256 = "postgres-graph-build", strings.Repeat("c", 64)
	failure := GraphBuildFailure{Code: "invalid_artifact", RequestID: "postgres-graph-failure"}
	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	counts := func() (int, int) {
		t.Helper()
		var builds, events int
		if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM mantis.repository_graph_builds WHERE project_id=$1 AND repository_id=$2),
			(SELECT count(*) FROM mantis.project_events WHERE project_id=$1 AND kind IN ('repository_graph_prepared','repository_graph_failed'))`,
			input.Project, input.RepositoryID).Scan(&builds, &events); err != nil {
			t.Fatal(err)
		}
		return builds, events
	}
	beforeBuilds, beforeEvents := counts()
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT deny_preparation_receipt CHECK (kind<>'prepare-graph-build') NOT VALID`)
	if _, err := runtime.PrepareGraphBuild(ctx, owner, input); err == nil {
		t.Fatal("rejected preparation receipt still committed")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT deny_preparation_receipt`)
	if builds, events := counts(); builds != beforeBuilds || events != beforeEvents {
		t.Fatalf("rejected graph preparation changed builds or events: %d/%d", builds, events)
	}
	build, err := runtime.PrepareGraphBuild(ctx, owner, input)
	if err != nil || build.State != "building" {
		t.Fatalf("prepare a native PostgreSQL graph: %+v (%v)", build, err)
	}
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT deny_failure_receipt CHECK (kind<>'fail-graph-build') NOT VALID`)
	if _, err := runtime.ReportGraphBuildFailure(ctx, owner, input.RepositoryRef, build.ID, failure); err == nil {
		t.Fatal("rejected failure receipt still committed")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT deny_failure_receipt`)
	if builds, events := counts(); builds != beforeBuilds+1 || events != beforeEvents+1 {
		t.Fatalf("rejected graph failure changed builds or events: %d/%d", builds, events)
	}
	if prior, err := runtime.schema.ReadRuntimeGraphBuild(ctx, storage.RuntimeRepositoryRef{ProjectKey: runtime.projectKey(input.Project), RepositoryID: input.RepositoryID}, owner.runtimeCredential, build.ID); err != nil || prior != build {
		t.Fatalf("receipt failure changed the original build: %+v (%v)", prior, err)
	}
	failed, err := runtime.ReportGraphBuildFailure(ctx, owner, input.RepositoryRef, build.ID, failure)
	if err != nil || failed.State != "failed" {
		t.Fatalf("record a native PostgreSQL graph failure: %+v (%v)", failed, err)
	}
	latest := input
	latest.RequestID = ""
	replacement, err := runtime.PrepareGraphBuild(ctx, owner, latest)
	if err != nil || replacement.ID == build.ID || replacement.State != "building" {
		t.Fatalf("prepare a replacement PostgreSQL graph: %+v (%v)", replacement, err)
	}
	return input, build, failure, failed, replacement
}

const planControlCutoverChecklist = "# Acceptance\n- [ ] 1.1 Verify OpenSpec stage replay\n"

type planControlCutoverFixture struct {
	start   PlanStageInput
	stage   PlanStage
	review  ReviewPlanImportConflictInput
	inline  PlanBundleInput
	preview PlanImportPreview
}

func cutoverPlanControlInput(label string) PlanStageInput {
	return PlanStageInput{Bundle: PlanBundleInput{Project: "demo", Change: label + "-plan-control"},
		FileProofs: map[string]PlanStageFileProof{"tasks.md": {Size: len(planControlCutoverChecklist), SHA256: hash(planControlCutoverChecklist)}},
		RequestID:  label + "-start-plan-stage"}
}

func cutoverInlinePreviewInput(stage PlanStageInput) PlanBundleInput {
	return PlanBundleInput{Project: stage.Bundle.Project, Change: stage.Bundle.Change, Goal: "Unpublished preview before cutover",
		Files: map[string]string{"tasks.md": planControlCutoverChecklist}, RequestID: stage.RequestID + "-inline"}
}

func cutoverPlanControlStageFile(input PlanStageInput, stage PlanStage) PutPlanStageFileInput {
	return PutPlanStageFileInput{PlanStageRef: PlanStageRef{Project: input.Bundle.Project, Change: input.Bundle.Change, StageID: stage.StageID},
		Path: "tasks.md", ContentBase64: base64.StdEncoding.EncodeToString([]byte(planControlCutoverChecklist))}
}

func cutoverPlanControlApply(ref PlanStageRef, preview PlanImportPreview) ApplyPlanBundleInput {
	return ApplyPlanBundleInput{Project: ref.Project, Change: ref.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
}

func sourcePlanControlFixture(t *testing.T, live *Store, owner Actor) planControlCutoverFixture {
	t.Helper()
	ctx := t.Context()
	input := cutoverPlanControlInput("sqlite")
	stage, err := live.StartPlanStage(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	file := cutoverPlanControlStageFile(input, stage)
	if _, err := live.PutPlanStageFile(ctx, owner, file); err != nil {
		t.Fatal(err)
	}
	preview, err := live.PreviewPlanStage(ctx, owner, file.PlanStageRef)
	if err != nil {
		t.Fatal(err)
	}
	inline := cutoverInlinePreviewInput(input)
	original, err := live.PreviewPlanBundle(ctx, owner, inline)
	if err != nil || original.ImportID == preview.ImportID || original.ExpectedPlanVersion != 0 {
		t.Fatalf("could not create the original SQLite inline preview: %+v (%v)", original, err)
	}
	if _, err := live.ApplyPlanBundle(ctx, owner, cutoverPlanControlApply(file.PlanStageRef, preview)); err != nil {
		t.Fatal(err)
	}
	scope := PlanImportHistoryInput{Project: file.Project, Change: file.Change}
	observe := func() PlanImportConflict {
		t.Helper()
		err := live.reportPlanImportConflict(ctx, owner, scope.Project, scope.Change, "apply", preview.ImportID, fault("VERSION_CONFLICT", "Inspect the current plan."))
		if PublicFault(err).Code != "VERSION_CONFLICT" {
			t.Fatal(err)
		}
		pending, err := live.PlanImportConflicts(ctx, owner, scope)
		if err != nil || len(pending) != 1 {
			t.Fatalf("expected a pending SQLite import conflict: %+v (%v)", pending, err)
		}
		return pending[0]
	}
	review := ReviewPlanImportConflictInput{PlanImportHistoryInput: scope, ID: observe().ID, RequestID: "sqlite-plan-conflict-review"}
	if _, err := live.ReviewPlanImportConflict(ctx, owner, review); err != nil {
		t.Fatal(err)
	}
	if observe().ID != review.ID {
		t.Fatal("SQLite conflict did not recur")
	}
	return planControlCutoverFixture{start: input, stage: stage, review: review, inline: inline, preview: original}
}

func nativePlanControlFixture(t *testing.T, db *pgxpool.Pool, schema *pg.Schema, runtime *PostgresRuntime, owner Actor, ownerToken string) planControlCutoverFixture {
	t.Helper()
	ctx := t.Context()
	input := cutoverPlanControlInput("postgres")
	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	readCounts := func() (int, int) {
		t.Helper()
		var stages, events int
		if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM mantis.plan_stages WHERE project_id=$1 AND change_key=$2),
			(SELECT count(*) FROM mantis.project_events WHERE project_id=$1 AND kind IN ('plan_stage_started','plan_import_conflict_reviewed'))`,
			input.Bundle.Project, input.Bundle.Change).Scan(&stages, &events); err != nil {
			t.Fatal(err)
		}
		return stages, events
	}
	beforeStages, beforeEvents := readCounts()
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT reject_plan_stage_receipt CHECK (kind<>'start-plan-stage') NOT VALID`)
	if _, err := runtime.startPlanStage(ctx, owner, input); err == nil {
		t.Fatal("a rejected stage receipt still committed")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT reject_plan_stage_receipt`)
	if stages, events := readCounts(); stages != beforeStages || events != beforeEvents {
		t.Fatalf("stage receipt failure changed data or audit: %d/%d", stages, events)
	}
	stage, err := runtime.startPlanStage(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	file := cutoverPlanControlStageFile(input, stage)
	if _, err := runtime.putPlanStageFile(ctx, owner, file); err != nil {
		t.Fatal(err)
	}
	preview, err := runtime.previewPlanStage(ctx, owner, file.PlanStageRef)
	if err != nil {
		t.Fatal(err)
	}
	inline := cutoverInlinePreviewInput(input)
	original, err := runtime.previewPlanBundle(ctx, owner, inline)
	if err != nil || original.ImportID == preview.ImportID || original.ExpectedPlanVersion != 0 {
		t.Fatalf("could not create the original PostgreSQL inline preview: %+v (%v)", original, err)
	}
	if _, err := runtime.applyPlanBundle(ctx, owner, cutoverPlanControlApply(file.PlanStageRef, preview)); err != nil {
		t.Fatal(err)
	}
	scope := PlanImportHistoryInput{Project: file.Project, Change: file.Change}
	key := runtime.projectKey(scope.Project)
	conflict := storage.PlanImportConflict{ID: "postgres-plan-control-conflict", Phase: "apply", SourceID: preview.ImportID,
		Code: "VERSION_CONFLICT", Message: "Inspect the current plan."}
	observe := func() {
		t.Helper()
		if err := schema.RecordRuntimePlanConflict(ctx, key, ownerToken, scope.Change, conflict); err != nil {
			t.Fatal(err)
		}
	}
	observe()
	review := ReviewPlanImportConflictInput{PlanImportHistoryInput: scope, ID: conflict.ID, RequestID: "postgres-plan-conflict-review"}
	_, oldAudit := readCounts()
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT reject_plan_review_receipt CHECK (kind<>'review-plan-import-conflict') NOT VALID`)
	if _, err := runtime.reviewPlanConflict(ctx, owner, review); err == nil {
		t.Fatal("a rejected review receipt still committed")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT reject_plan_review_receipt`)
	if _, events := readCounts(); events != oldAudit {
		t.Fatalf("review receipt failure appended an event: %d to %d", oldAudit, events)
	}
	if pending, err := runtime.listPlanConflicts(ctx, owner, scope); err != nil || len(pending) != 1 || pending[0].ID != conflict.ID {
		t.Fatalf("review receipt failure hid the conflict: %+v (%v)", pending, err)
	}
	if _, err := runtime.reviewPlanConflict(ctx, owner, review); err != nil {
		t.Fatal(err)
	}
	observe()
	return planControlCutoverFixture{start: input, stage: stage, review: review, inline: inline, preview: original}
}
