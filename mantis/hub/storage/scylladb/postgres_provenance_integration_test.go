// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package scylladb

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

// TestScyllaCredentialProvenanceStagesAndRechecksRework verifies history and live eligibility together.
func TestScyllaCredentialProvenanceStagesAndRechecksRework(t *testing.T) {
	ctx := t.Context()
	query, target := postgresStageFixture(t, "MANTIS_POSTGRES_SCYLLA_PROVENANCE_TEST_DSN", "scylla-provenance-target")
	backend := newProtectionTestBackend()
	source := &TenantStore{db: backend}
	key, _ := setupRuntimeFixture(t, source)
	const peerBearer = "fixture-peer-credential"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer,
		Credential: peerBearer, ID: "peer", Name: "Peer", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	issue := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "peer",
		OwnerCredential: testOwnerBearer, NewCredential: "fixture-peer-independent-token", Label: "Peer terminal",
		Channel: storage.CredentialChannelMCP, Lifetime: time.Hour, RequestID: "peer-issuance"}
	backend.loseCASReply = true
	issued, err := source.IssueRuntimeCredential(ctx, issue)
	if err != nil || issued.Token != issue.NewCredential {
		t.Fatalf("source credential issuance failed: %v", err)
	}
	issue.NewCredential = "fixture-unused-source-replay-candidate"
	peer := &TenantStore{db: backend}
	sourceReplay, err := peer.IssueRuntimeCredential(ctx, issue)
	if err != nil || sourceReplay.TokenID != issued.TokenID || sourceReplay.Token != issued.Token {
		t.Fatalf("source replay did not recover the credential after a lost CAS reply: %v", err)
	}
	draft := taskBatch(key, testAgentBearer, "create-provenance")
	draft.Drafts = append(draft.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Second"})
	tasks, err := source.CreateRuntimeTasks(ctx, draft)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("source did not create the two provenance tasks: %v", err)
	}
	pending := submitForReview(t, source, key, tasks[0].ID, "pending-review")
	rejected := submitForReview(t, source, key, tasks[1].ID, "rejected-review")
	ownerAccess := storage.TaskAccess{ProjectKey: key, TaskID: tasks[1].ID, Credential: testOwnerBearer}
	if _, err := source.Review(ctx, storage.TaskReview{TaskAccess: ownerAccess, Verdict: "reject", Note: "Please revise.",
		Revision: rejected.SubmissionRevision, RequestID: "reject-before-migration"}); err != nil {
		t.Fatal(err)
	}
	freeze, err := source.BeginTenantWriteFreeze(ctx, key.Tenant, "provenance-cutover")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projection.Preferences) != 1 || len(projection.History.Submissions) != 2 {
		t.Fatalf("source did not preserve submission and rework credential links: %v", err)
	}
	stage, err := target.StageScyllaCutover(ctx, freeze.ID, projection)
	if err != nil || stage.Copied["scylla_task_credential_provenance"] != 3 || stage.Copied["credential_issuance_receipts"] != 1 || len(stage.Deferred) != 0 {
		t.Fatalf("provenance did not advance from deferred to staged: %v %v", stage.Deferred, err)
	}
	original := contentRef([]byte(testAgentBearer))
	verifyCredentialProvenance(t, query, tasks[0].ID, "submission", pending.SubmissionRevision, original, nil)
	window := projection.Preferences[0].Until
	verifyCredentialProvenance(t, query, tasks[1].ID, "rework", rejected.SubmissionRevision, original, &window)
	verifyProvenanceRestage(t, query, target, projection, freeze.ID, stage)

	if _, err := target.SealableScyllaCutover(ctx, key.Tenant, freeze.ID, stage.TargetID, "wrong-fixture-owner"); err == nil {
		t.Fatal("accepted an invalid Owner before sealing the source")
	}
	if _, err := target.SealableScyllaCutover(ctx, key.Tenant, freeze.ID, "other-target", testOwnerBearer); err == nil {
		t.Fatal("accepted the wrong PostgreSQL target identity")
	}
	ready, err := target.SealableScyllaCutover(ctx, key.Tenant, freeze.ID, stage.TargetID, testOwnerBearer)
	if err != nil || stage.ScyllaSource == nil || ready != *stage.ScyllaSource {
		t.Fatalf("could not verify the staged destination: %v", err)
	}
	proof, err := source.SealTenantCutover(ctx, freeze, ready)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.EndTenantWriteFreeze(ctx, freeze); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("source thawed after exclusive seal: %v", err)
	}
	wrongProof := proof
	wrongProof.Target.TargetID = "other-target"
	if _, err := target.ActivateScyllaCutover(ctx, wrongProof, testOwnerBearer); err == nil {
		t.Fatal("wrong target proof removed the write fence")
	}
	if _, err := query.Exec(ctx, `UPDATE mantis.tasks SET title='unexpected write' WHERE false`); err == nil {
		t.Fatal("the staged target accepted a write before consuming the source seal")
	}
	active, err := target.ActivateScyllaCutover(ctx, proof, testOwnerBearer)
	if err != nil || active.Phase != "active" || active.TargetID != stage.TargetID || active.Activation == nil || active.ScyllaSeal == nil || *active.ScyllaSeal != proof {
		t.Fatalf("target did not acquire write authority: %v", err)
	}
	repeated, err := target.ActivateScyllaCutover(ctx, proof, testOwnerBearer)
	if err != nil || !reflect.DeepEqual(active, repeated) {
		t.Fatalf("exact activation did not replay: %v", err)
	}
	if err := target.BootstrapRuntimeOwner(ctx, key.Tenant, testOwnerBearer); err != nil {
		t.Fatalf("target startup rejected the original Owner: %v", err)
	}
	if err := target.BootstrapRuntimeOwner(ctx, key.Tenant, "wrong-fixture-owner"); err == nil {
		t.Fatal("short unauthenticated Owner could enter the migrated tenant")
	}
	issue.NewCredential = "fixture-unused-replay-candidate"
	replayed, err := target.IssueRuntimeCredential(ctx, issue)
	if err != nil || replayed.TokenID != issued.TokenID || replayed.Token != issued.Token || replayed.Generation != issued.Generation ||
		!replayed.Expires.Equal(issued.Expires) {
		t.Fatalf("activated destination did not replay original ScyllaDB credential issuance: %v", err)
	}
	issue.TokenID = issued.TokenID
	if err := target.RevokeRuntimeCredential(ctx, issue); err != nil {
		t.Fatal(err)
	}
	issue.TokenID = ""
	if got, err := target.IssueRuntimeCredential(ctx, issue); got.Token != "" {
		t.Fatal("replay disclosed a revoked credential after cutover")
	} else {
		assertRuntimeFault(t, err, "CONFLICT")
	}
	peerClaim := storage.TaskClaimCommand{ProjectKey: key, TaskID: tasks[1].ID, Credential: peerBearer}
	assertFixturePreferenceBlocksPeer(t, target, peerClaim)
	actor := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, TokenID: "agent", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour}
	if err := target.RevokeRuntimeCredential(ctx, actor); err != nil {
		t.Fatal(err)
	}
	actor.NewCredential = "fixture-alternate-credential"
	alternate, err := target.IssueRuntimeCredential(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	assertFixturePreferenceBlocksPeer(t, target, peerClaim)
	actor.TokenID = alternate.TokenID
	if err := target.RevokeRuntimeCredential(ctx, actor); err != nil {
		t.Fatal(err)
	}
	actor.NewCredential = "fixture-scoped-credential"
	actor.PermissionPolicy = `[{"resource":"task","resource_id":"` + tasks[0].ID + `","action":"claim"}]`
	if _, err := target.IssueRuntimeCredential(ctx, actor); err != nil {
		t.Fatal(err)
	}
	if lease, err := target.TaskClaims().Claim(ctx, peerClaim); err != nil || lease == nil || lease.AgentID != "peer" {
		t.Fatalf("a credential scoped to another task blocked the peer: %v", err)
	}
	ownerAccess.TaskID = tasks[0].ID
	out, err := target.TaskReviews().Review(ctx, storage.TaskReview{TaskAccess: ownerAccess, Verdict: "reject", Note: "Target review.",
		Revision: pending.SubmissionRevision, RequestID: "reject-after-migration"})
	if err != nil || out.Status != "todo" {
		t.Fatalf("target review failed: %v", err)
	}
	verifyCredentialProvenance(t, query, tasks[0].ID, "rework", pending.SubmissionRevision, original, nil)
	raw, err := json.Marshal(out)
	if err != nil || strings.Contains(string(raw), original) || strings.Contains(string(raw), testAgentBearer) {
		t.Fatal("review result disclosed the original credential")
	}
}

// verifyCredentialProvenance checks the original credential by joining the stored tenant-scoped token.
func verifyCredentialProvenance(t *testing.T, query *pgx.Conn, task, kind string, revision int64, digest string, window *time.Time) {
	t.Helper()
	var found bool
	err := query.QueryRow(t.Context(), `SELECT EXISTS(
		SELECT 1 FROM mantis.scylla_task_credential_provenance p
		JOIN mantis.agent_tokens c ON (c.tenant_id,c.token_id)=(p.tenant_id,p.token_id)
		WHERE p.task_id=$1 AND p.kind=$2 AND p.submission_revision=$3 AND c.token_hash=$4
		AND (CASE WHEN $2='submission' THEN p.valid_until IS NULL
			ELSE p.valid_until IS NOT NULL AND ($5::timestamptz IS NULL OR p.valid_until=$5) END)
	)`, task, kind, revision, digest, window).Scan(&found)
	if err != nil || !found {
		t.Fatalf("historical %s credential or revision changed: %v", kind, err)
	}
}

// verifyProvenanceRestage reconstructs an isolated SQL 043 stage and tests upgrade plus replay.
func verifyProvenanceRestage(t *testing.T, query *pgx.Conn, target *postgres.Schema, image storage.RuntimeArchive,
	operation string, want storage.CutoverStage) {
	t.Helper()
	ctx := t.Context()
	if _, err := query.Exec(ctx, `DROP TABLE mantis.knowledge_retention_batches, mantis.scylla_task_credential_provenance, mantis.mongo_project_clock_floors,
		mantis.mongo_project_grant_epochs, mantis.mongo_credential_grant_epochs, mantis.rule_catalog_receipts, mantis.legacy_rule_publish_receipts;
		ALTER TABLE mantis.runner_dispatches DROP COLUMN result_evidence_sha256;
		ALTER TABLE mantis.project_events DROP COLUMN expiry_batch;
		ALTER TABLE mantis.runner_dispatch_outbox DROP COLUMN progress_observation_id;
		ALTER TABLE mantis.plan_import_conflicts DROP COLUMN message_ciphertext;
		ALTER TABLE mantis.memory_file_pins DROP COLUMN pinned_by, DROP COLUMN pinned_at;
		ALTER TABLE mantis.cutover_target_stage DROP COLUMN scylla_seal,
			DROP COLUMN mongo_source_id, DROP COLUMN mongo_tenant_sha256, DROP COLUMN mongo_catalog_version, DROP COLUMN mongo_seal;
		DELETE FROM mantis.schema_migrations WHERE version>43;
		UPDATE mantis.cutover_target_stage SET copied=copied-'scylla_task_credential_provenance',
			deferred=deferred || '{"submission-credentials":2,"preference-credentials":1}'::jsonb WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	before, err := target.CutoverTarget(ctx)
	if err != nil || before.TargetID != want.TargetID || before.Deferred["submission-credentials"] != 2 {
		t.Fatalf("could not reconstruct the previous stage: %v", err)
	}
	status, err := target.Migrate(ctx)
	if err != nil || status.Version != status.TargetVersion || len(status.Recorded) != status.TargetVersion-43 {
		t.Fatalf("could not upgrade the previously staged target: %v", err)
	}
	mapped, err := target.StageScyllaCutover(ctx, operation, image)
	if err != nil || !reflect.DeepEqual(mapped, want) {
		t.Fatalf("restaging changed the original target identity or receipt: %v", err)
	}
}

// assertFixturePreferenceBlocksPeer confirms the reserved task was not leased to the peer.
func assertFixturePreferenceBlocksPeer(t *testing.T, target *postgres.Schema, claim storage.TaskClaimCommand) {
	t.Helper()
	lease, err := target.TaskClaims().Claim(t.Context(), claim)
	if lease != nil {
		t.Fatal("peer took a task reserved for an eligible submitting Agent")
	}
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
}
