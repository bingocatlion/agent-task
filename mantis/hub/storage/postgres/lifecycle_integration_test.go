// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 35*time.Second)
	defer stop()
	config, err := pgxpool.ParseConfig(os.Getenv("MANTIS_POSTGRES_LEASE_TEST_DSN"))
	if err != nil || os.Getenv("MANTIS_POSTGRES_LEASE_TEST_DSN") == "" {
		t.Fatal("MANTIS_POSTGRES_LEASE_TEST_DSN must identify a fresh mantis_test_* database")
	}
	db, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var name string
	var empty bool
	if err := db.QueryRow(ctx, "SELECT current_database(),to_regnamespace('mantis') IS NULL").Scan(&name, &empty); err != nil ||
		!strings.HasPrefix(name, "mantis_test_") || !empty {
		t.Fatalf("expected a fresh lease fixture, got %q empty=%v: %v", name, empty, err)
	}
	keyFile := filepath.Join(t.TempDir(), "content-keys.json")
	keyBytes := make([]byte, 32)
	if _, err := rand.Read(keyBytes); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, fmt.Appendf(nil, `{"active":"retained","keys":{"retained":%q}}`, base64.StdEncoding.EncodeToString(keyBytes)), 0o600); err != nil {
		t.Fatal(err)
	}
	connect := func(id string) *Schema {
		t.Helper()
		s, err := Open(ctx, os.Getenv("MANTIS_POSTGRES_LEASE_TEST_DSN"), Options{InstanceID: id, ContentKeyFile: keyFile})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	a, b := connect("lease-a"), connect("lease-b")
	previous := connect("lease-previous")
	previous.scripts = previous.scripts[:taskClaimsVersion]
	before, err := previous.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO mantis.tenants(id) VALUES ('team');
		INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES ('team','demo','done');
		INSERT INTO mantis.agents(tenant_id,id,name) VALUES ('team','a','A'),('team','b','B');
		INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope) VALUES ('team','demo','a','write'),('team','demo','b','write');
		INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
			VALUES ('team','demo','first','work','1','First','1','manual',1,'todo'),
				('team','demo','second','work','2','Second','2','manual',2,'todo');`)
	const bearerA, bearerB = "fixture-team-a-original-credential", "fixture-team-b-original-credential"
	exec(`INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at)
		VALUES('team','a','a',$1,clock_timestamp()+interval '1 hour'),('team','b','b',$2,clock_timestamp()+interval '1 hour')`,
		credentialDigest(bearerA), credentialDigest(bearerB))
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status,submitted_by)
		VALUES ('team','demo','existing-review','work','3','Existing review','3','manual',3,'review','a')`)
	const existingToken = "claim_existing_lease_before_lifecycle_migration"
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status,
		version,attempt,lease_generation,holder_id,claim_digest,lease_until)
		VALUES ('team','demo','existing-lease','work','4','Existing lease','4','manual',4,'doing',
			4,2,3,'a',$1,clock_timestamp()+interval '10 minutes')`, credentialDigest(existingToken))
	previous.scripts = a.scripts[:runnerAutomaticVersion]
	priorRelease, err := previous.Migrate(ctx)
	if err != nil || before.Version != taskClaimsVersion || priorRelease.Version != runnerAutomaticVersion ||
		len(priorRelease.Recorded) != runnerAutomaticVersion-taskClaimsVersion || priorRelease.History[taskClaimsVersion-1] != before.History[taskClaimsVersion-1] {
		t.Fatalf("upgrade did not retain the SQL 003 migration ledger: %v", err)
	}
	oldSavedAt := time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC)
	exec(`INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
		VALUES ('team','demo','existing-lease','a','{"next_step":"Preserve the SQL 014 checkpoint","branch":"original","commit":"before-upgrade"}',$1)`, oldSavedAt)
	previous.scripts = a.scripts[:taskCheckpointHistoryVersion]
	after, err := previous.Migrate(ctx)
	if err != nil || after.Version != taskCheckpointHistoryVersion || len(after.Recorded) != 1 ||
		!slices.Equal(priorRelease.History, after.History[:runnerAutomaticVersion]) {
		t.Fatalf("SQL 015 did not preserve the prior migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:agentRegistrationsVersion]
	upgraded, err := previous.Migrate(ctx)
	if err != nil || upgraded.Version != agentRegistrationsVersion || len(upgraded.Recorded) != 1 ||
		!slices.Equal(after.History, upgraded.History[:taskCheckpointHistoryVersion]) {
		t.Fatalf("SQL 016 did not preserve the SQL 015 migration ledger: %v", err)
	}
	exec(`ALTER INDEX mantis.registrations_expiring RENAME TO fixture_hidden_expiry`)
	if _, err := previous.Audit(ctx); err == nil || !strings.Contains(err.Error(), "registration indexes") {
		t.Fatalf("startup audit accepted a missing registration index: %v", err)
	}
	exec(`ALTER INDEX mantis.fixture_hidden_expiry RENAME TO registrations_expiring`)
	if _, err := previous.Audit(ctx); err != nil {
		t.Fatalf("restored registration index did not pass audit: %v", err)
	}
	previous.scripts = a.scripts[:independentCredentialVersion]
	withIndependent, err := previous.Migrate(ctx)
	if err != nil || withIndependent.Version != independentCredentialVersion || len(withIndependent.Recorded) != 1 ||
		!slices.Equal(upgraded.History, withIndependent.History[:agentRegistrationsVersion]) {
		t.Fatalf("SQL 017 did not preserve the SQL 016 migration ledger: %v", err)
	}
	exec(`ALTER INDEX mantis.agent_tokens_agent_generation RENAME TO fixture_hidden_generation`)
	if _, err := previous.Audit(ctx); err == nil || !strings.Contains(err.Error(), "generation index") {
		t.Fatalf("startup audit accepted a missing credential generation index: %v", err)
	}
	exec(`ALTER INDEX mantis.fixture_hidden_generation RENAME TO agent_tokens_agent_generation`)
	previous.scripts = a.scripts[:credentialChannelsVersion]
	withChannels, err := previous.Migrate(ctx)
	if err != nil || withChannels.Version != credentialChannelsVersion || len(withChannels.Recorded) != 1 ||
		!slices.Equal(withIndependent.History, withChannels.History[:independentCredentialVersion]) {
		t.Fatalf("SQL 018 did not preserve the SQL 017 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.agent_tokens ALTER COLUMN channel SET DEFAULT 'mcp'`)
	if _, err := previous.Audit(ctx); err == nil || !strings.Contains(err.Error(), "channel default") {
		t.Fatalf("startup audit accepted an incorrect legacy migration default: %v", err)
	}
	exec(`ALTER TABLE mantis.agent_tokens ALTER COLUMN channel SET DEFAULT 'both'`)
	previous.scripts = a.scripts[:agentProjectGrantsVersion]
	withProjectGrants, err := previous.Migrate(ctx)
	if err != nil || withProjectGrants.Version != agentProjectGrantsVersion || len(withProjectGrants.Recorded) != 1 ||
		!slices.Equal(withChannels.History, withProjectGrants.History[:credentialChannelsVersion]) {
		t.Fatalf("SQL 019 did not preserve the SQL 018 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.project_grants DISABLE TRIGGER agent_home_project`)
	if _, err := previous.Audit(ctx); err == nil || !strings.Contains(err.Error(), "project-grant state") {
		t.Fatalf("startup audit accepted a disabled home project trigger: %v", err)
	}
	exec(`ALTER TABLE mantis.project_grants ENABLE TRIGGER agent_home_project`)
	previous.scripts = a.scripts[:credentialPermissionsVersion]
	withPermissions, err := previous.Migrate(ctx)
	if err != nil || withPermissions.Version != credentialPermissionsVersion || len(withPermissions.Recorded) != 1 ||
		!slices.Equal(withProjectGrants.History, withPermissions.History[:agentProjectGrantsVersion]) {
		t.Fatalf("SQL 020 did not preserve the SQL 019 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.agent_tokens ALTER COLUMN permission_policy SET DEFAULT '[]'`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "credential permission default") {
		t.Fatalf("startup audit accepted an incorrect credential permission default: %v", err)
	}
	exec(`ALTER TABLE mantis.agent_tokens ALTER COLUMN permission_policy SET DEFAULT ''`)
	exec(`INSERT INTO mantis.plans(tenant_id,project_id,change_key) VALUES('team','demo','old-document')`)
	ring, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	const legacyDocumentContent = "OpenSpec publication written before SQL 021"
	legacyKeys := runtimePlanKeys{keyring: ring, project: "demo", scope: "mantis-postgres-plan/v1:team"}
	sealed, err := legacyKeys.seal([]byte(legacyDocumentContent), "plan-document", "old-document", "design.md", "1")
	if err != nil {
		t.Fatal(err)
	}
	tag, err := ring.VerificationTag("retained", legacyKeys.scope)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO mantis.plan_content_keys(tenant_id,project_id,key_id,verification_tag) VALUES('team','demo','retained',$1)`, tag)
	exec(`INSERT INTO mantis.plan_documents(tenant_id,project_id,change_key,name,version,media_type,author,created_at,content_size,content)
		VALUES('team','demo','old-document','design.md',1,'text/markdown','a',clock_timestamp(),$1,$2)`, len(legacyDocumentContent), sealed)
	previous.scripts = a.scripts[:documentScopesVersion]
	withDocuments, err := previous.Migrate(ctx)
	if err != nil || withDocuments.Version != documentScopesVersion || len(withDocuments.Recorded) != 1 ||
		!slices.Equal(withPermissions.History, withDocuments.History[:credentialPermissionsVersion]) {
		t.Fatalf("SQL 021 did not preserve the SQL 020 migration ledger: %v", err)
	}
	oldRef := storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: "demo", Change: "old-document"}, Name: "design.md", Version: 1}
	document, err := b.ReadRuntimePlanDocument(ctx, storage.ProjectKey{Tenant: "team", Project: "demo"}, bearerA, oldRef)
	if err != nil || string(document.Content) != legacyDocumentContent || document.Version != 1 {
		t.Fatalf("SQL 021 changed a prior encrypted OpenSpec revision: %v", err)
	}
	exec(`ALTER TABLE mantis.plan_documents DROP CONSTRAINT documents_task_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "document identities") {
		t.Fatalf("startup audit accepted a missing document task scope: %v", err)
	}
	exec(`ALTER TABLE mantis.plan_documents ADD CONSTRAINT documents_task_fk
		FOREIGN KEY (tenant_id,project_id,bound_task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)`)
	previous.scripts = a.scripts[:memoryRecordsVersion]
	withMemory, err := previous.Migrate(ctx)
	if err != nil || withMemory.Version != memoryRecordsVersion || len(withMemory.Recorded) != 1 ||
		!slices.Equal(withDocuments.History, withMemory.History[:documentScopesVersion]) {
		t.Fatalf("SQL 022 did not preserve the SQL 021 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_tombstones DROP CONSTRAINT memory_tombstones_version_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "memory identities or version references") {
		t.Fatalf("startup audit accepted a missing memory revision reference: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_tombstones ADD CONSTRAINT memory_tombstones_version_fk
		FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,through_version)
		REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)`)
	memoryKey := storage.ProjectKey{Tenant: "team", Project: "demo"}
	oldMemory := storage.MemoryRef{Project: "demo", Scope: "project", Key: "before-file-sync"}
	if _, err := b.PutRuntimeMemory(ctx, memoryKey, bearerA, storage.RuntimeMemoryWrite{MemoryRef: oldMemory, Body: "before SQL 023"}); err != nil {
		t.Fatalf("write on SQL 022: %v", err)
	}
	previous.scripts = a.scripts[:memoryFileSyncVersion]
	withFileSync, err := previous.Migrate(ctx)
	if err != nil || withFileSync.Version != memoryFileSyncVersion || len(withFileSync.Recorded) != 1 ||
		!slices.Equal(withMemory.History, withFileSync.History[:memoryRecordsVersion]) {
		t.Fatalf("SQL 023 did not preserve the SQL 022 migration ledger: %v", err)
	}
	if read, err := b.ReadRuntimeMemory(ctx, memoryKey, bearerA, oldMemory); err != nil || read.Body != "before SQL 023" || read.Version != 1 {
		t.Fatalf("SQL 023 changed a prior encrypted memory: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_file_conflicts DROP CONSTRAINT memory_file_conflicts_observed_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "conflict revision references") {
		t.Fatalf("startup audit accepted a missing conflict revision reference: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_file_conflicts ADD CONSTRAINT memory_file_conflicts_observed_fk
		FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,observed_version)
		REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)`)
	oldFile := storage.MemoryFileRef{Project: "demo", Machine: "upgrade", LogicalPath: "AGENTS.md"}
	oldFileRef := oldFile.Address()
	firstBody, err := legacyKeys.seal([]byte("before-retention"), "memory", "file", "", "", oldFileRef.Key, "1")
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version,body,body_size,author,created_at)
		VALUES ('team','demo','file','','',$1,1,$2,$3,'a',clock_timestamp())`, oldFileRef.Key, firstBody, len("before-retention"))
	candidateBody := "queued before upgrade"
	candidateDigest := credentialDigest(candidateBody)
	id := storage.FileMemoryConflictID(oldFile, 1, 1, candidateDigest)
	sealedCandidate, err := legacyKeys.seal([]byte(candidateBody), memoryCandidateBinding(oldFile, id, 1, 1, candidateDigest)...)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO mantis.memory_file_conflicts(tenant_id,project_id,id,machine,logical_path,base_version,
		observed_version,incoming_body,incoming_digest,created_by,created_at)
		VALUES('team','demo',$1,$2,$3,1,1,$4,$5,'a',clock_timestamp())`, id, oldFile.Machine, oldFile.LogicalPath, sealedCandidate, candidateDigest)
	previous.scripts = a.scripts[:memoryFileRetentionVersion]
	withRetention, err := previous.Migrate(ctx)
	if err != nil || withRetention.Version != memoryFileRetentionVersion || len(withRetention.Recorded) != 1 ||
		!slices.Equal(withFileSync.History, withRetention.History[:memoryFileSyncVersion]) {
		t.Fatalf("SQL 024 did not preserve the SQL 023 migration ledger: %v", err)
	}
	var previousBase int
	var previousCandidate []byte
	if err := db.QueryRow(ctx, `SELECT bound_base_version,incoming_body FROM mantis.memory_file_conflicts
		WHERE tenant_id='team' AND project_id='demo' AND id=$1`, id).Scan(&previousBase, &previousCandidate); err != nil ||
		previousBase != 1 || !slices.Equal(previousCandidate, sealedCandidate) {
		t.Fatalf("SQL 024 changed the physical reference or the prior conflict contents: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_file_pins DROP CONSTRAINT memory_file_pins_version_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "file pin references") {
		t.Fatalf("startup audit accepted a missing pin version reference: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_file_pins ADD CONSTRAINT memory_file_pins_version_fk
		FOREIGN KEY (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
		REFERENCES mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)`)
	previous.scripts = a.scripts[:memorySearchVersion]
	withSearch, err := previous.Migrate(ctx)
	if err != nil || withSearch.Version != memorySearchVersion || len(withSearch.Recorded) != 1 ||
		!slices.Equal(withRetention.History, withSearch.History[:memoryFileRetentionVersion]) {
		t.Fatalf("SQL 025 did not preserve the SQL 024 migration ledger: %v", err)
	}
	var queuedSearchVersion int
	if err := db.QueryRow(ctx, `SELECT version FROM mantis.memory_search_outbox
		WHERE tenant_id='team' AND project_id='demo' AND scope='project' AND memory_key='before-file-sync'`).Scan(&queuedSearchVersion); err != nil || queuedSearchVersion != 1 {
		t.Fatalf("SQL 025 did not enqueue the existing project memory: %d, %v", queuedSearchVersion, err)
	}
	exec(`ALTER TABLE mantis.memory_entries DISABLE TRIGGER memory_search_entry_change`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "memory search revision keys") {
		t.Fatalf("startup audit accepted disabled search change capture: %v", err)
	}
	exec(`ALTER TABLE mantis.memory_entries ENABLE TRIGGER memory_search_entry_change`)
	previous.scripts = a.scripts[:ruleSetReleaseVersion]
	withRules, err := previous.Migrate(ctx)
	if err != nil || withRules.Version != ruleSetReleaseVersion || len(withRules.Recorded) != 1 ||
		!slices.Equal(withSearch.History, withRules.History[:memorySearchVersion]) {
		t.Fatalf("SQL 026 did not preserve the SQL 025 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.project_rule_sets DROP CONSTRAINT project_rule_sets_pin_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "rule set release keys") {
		t.Fatalf("startup audit accepted an unguarded rule release pin: %v", err)
	}
	exec(`ALTER TABLE mantis.project_rule_sets ADD CONSTRAINT project_rule_sets_pin_fk
		FOREIGN KEY (tenant_id,slug,pinned_release) REFERENCES mantis.rule_set_releases(tenant_id,slug,release)`)

	exec(`INSERT INTO mantis.rule_sets(tenant_id,slug,name,is_global,author,created_at,default_vars)
		VALUES ('team','existing-policy','Existing policy',false,'a',clock_timestamp(),'{}');
		INSERT INTO mantis.rule_set_releases(tenant_id,slug,release,request_id,fingerprint,notes,author,created_at,default_vars)
		VALUES ('team','existing-policy',1,'existing-policy-release',repeat('a',64),'','a',clock_timestamp(),'{"procedure":"review"}');
		INSERT INTO mantis.project_rule_sets(tenant_id,project_id,slug,pinned_release,priority)
		VALUES ('team','demo','existing-policy',1,0)`)
	previous.scripts = a.scripts[:ruleDelegationVersion]
	withDelegation, err := previous.Migrate(ctx)
	if err != nil || withDelegation.Version != ruleDelegationVersion || len(withDelegation.Recorded) != 1 ||
		!slices.Equal(withRules.History, withDelegation.History[:ruleSetReleaseVersion]) {
		t.Fatalf("SQL 027 did not preserve the SQL 026 migration ledger: %v", err)
	}
	var pinnedRelease int
	if err := db.QueryRow(ctx, `SELECT pinned_release FROM mantis.project_rule_sets
		WHERE tenant_id='team' AND project_id='demo' AND slug='existing-policy'`).Scan(&pinnedRelease); err != nil || pinnedRelease != 1 {
		t.Fatalf("SQL 027 changed the existing release pin: %d, %v", pinnedRelease, err)
	}
	exec(`ALTER TABLE mantis.rule_grants DROP CONSTRAINT rule_grants_token_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "rule delegation keys") {
		t.Fatalf("startup audit accepted a missing rule grant credential reference: %v", err)
	}
	exec(`ALTER TABLE mantis.rule_grants ADD CONSTRAINT rule_grants_token_fk FOREIGN KEY (tenant_id,token_id)
		REFERENCES mantis.agent_tokens(tenant_id,token_id) ON DELETE CASCADE`)
	previous.scripts = a.scripts[:ruleWorkspaceVersion]
	workspaces, err := previous.Migrate(ctx)
	if err != nil || workspaces.Version != ruleWorkspaceVersion || len(workspaces.Recorded) != 1 ||
		!slices.Equal(withDelegation.History, workspaces.History[:ruleDelegationVersion]) {
		t.Fatalf("SQL 028 did not preserve the SQL 027 migration ledger: %v", err)
	}
	exec(`DROP INDEX mantis.rule_sync_states_recent_principal`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "workspace rule receipt keys") {
		t.Fatalf("startup audit accepted a missing workspace receipt principal index: %v", err)
	}
	exec(`CREATE INDEX rule_sync_states_recent_principal ON mantis.rule_sync_states(tenant_id,project_id,principal_id,synced_at DESC)`)
	previous.scripts = a.scripts[:cutoverTargetVersion]
	cutover, err := previous.Migrate(ctx)
	if err != nil || cutover.Version != cutoverTargetVersion || len(cutover.Recorded) != 1 ||
		!slices.Equal(workspaces.History, cutover.History[:ruleWorkspaceVersion]) {
		t.Fatalf("SQL 029 did not preserve the SQL 028 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverHistoryVersion]
	cutoverHistory, err := previous.Migrate(ctx)
	if err != nil || cutoverHistory.Version != cutoverHistoryVersion || len(cutoverHistory.Recorded) != 1 ||
		!slices.Equal(cutover.History, cutoverHistory.History[:cutoverTargetVersion]) {
		t.Fatalf("SQL 030 did not preserve the SQL 029 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverRunnerVersion]
	cutoverRunner, err := previous.Migrate(ctx)
	if err != nil || cutoverRunner.Version != cutoverRunnerVersion || len(cutoverRunner.Recorded) != 1 ||
		!slices.Equal(cutoverHistory.History, cutoverRunner.History[:cutoverHistoryVersion]) {
		t.Fatalf("SQL 031 did not preserve the SQL 030 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverTaskReceiptsVersion]
	cutoverReceipts, err := previous.Migrate(ctx)
	if err != nil || cutoverReceipts.Version != cutoverTaskReceiptsVersion || len(cutoverReceipts.Recorded) != 1 ||
		!slices.Equal(cutoverRunner.History, cutoverReceipts.History[:cutoverRunnerVersion]) {
		t.Fatalf("SQL 032 did not preserve the SQL 031 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverLeaseReceiptsVersion]
	leaseReceipts, err := previous.Migrate(ctx)
	if err != nil || leaseReceipts.Version != cutoverLeaseReceiptsVersion || len(leaseReceipts.Recorded) != 1 ||
		!slices.Equal(cutoverReceipts.History, leaseReceipts.History[:cutoverTaskReceiptsVersion]) {
		t.Fatalf("SQL 033 did not preserve the SQL 032 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:legacyRulesVersion]
	legacyRules, err := previous.Migrate(ctx)
	if err != nil || legacyRules.Version != legacyRulesVersion || len(legacyRules.Recorded) != 1 ||
		!slices.Equal(leaseReceipts.History, legacyRules.History[:cutoverLeaseReceiptsVersion]) {
		t.Fatalf("SQL 034 did not preserve the SQL 033 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverIdentityVersion]
	identity, err := previous.Migrate(ctx)
	if err != nil || identity.Version != cutoverIdentityVersion || len(identity.Recorded) != 1 ||
		!slices.Equal(legacyRules.History, identity.History[:legacyRulesVersion]) {
		t.Fatalf("SQL 035 did not preserve the SQL 034 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverActivationVersion]
	activation, err := previous.Migrate(ctx)
	if err != nil || activation.Version != cutoverActivationVersion || len(activation.Recorded) != 1 ||
		!slices.Equal(identity.History, activation.History[:cutoverIdentityVersion]) {
		t.Fatalf("SQL 036 did not preserve the SQL 035 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverReturnVersion]
	returnFreeze, err := previous.Migrate(ctx)
	if err != nil || returnFreeze.Version != cutoverReturnVersion || len(returnFreeze.Recorded) != 1 ||
		!slices.Equal(activation.History, returnFreeze.History[:cutoverActivationVersion]) {
		t.Fatalf("SQL 037 did not preserve the SQL 036 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverReturnSealVersion]
	returnSeal, err := previous.Migrate(ctx)
	if err != nil || returnSeal.Version != cutoverReturnSealVersion || len(returnSeal.Recorded) != 1 ||
		!slices.Equal(returnFreeze.History, returnSeal.History[:cutoverReturnVersion]) {
		t.Fatalf("SQL 038 did not preserve the SQL 037 migration ledger: %v", err)
	}
	previous.scripts = a.scripts[:cutoverNoteReceiptsVersion]
	noteReceipts, err := previous.Migrate(ctx)
	if err != nil || noteReceipts.Version != cutoverNoteReceiptsVersion || len(noteReceipts.Recorded) != 1 ||
		!slices.Equal(returnSeal.History, noteReceipts.History[:cutoverReturnSealVersion]) {
		t.Fatalf("SQL 039 did not preserve the SQL 038 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "cutover note receipt constraint") {
		t.Fatalf("startup audit accepted a missing task-note receipt constraint: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts ADD CONSTRAINT cutover_task_receipts_kind_check
		CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note'))`)
	previous.scripts = a.scripts[:cutoverCheckpointReceiptsVersion]
	checkpointReceipts, err := previous.Migrate(ctx)
	if err != nil || checkpointReceipts.Version != cutoverCheckpointReceiptsVersion || len(checkpointReceipts.Recorded) != 1 ||
		!slices.Equal(noteReceipts.History, checkpointReceipts.History[:cutoverNoteReceiptsVersion]) {
		t.Fatalf("SQL 040 did not preserve the SQL 039 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check`)
	exec(`ALTER TABLE mantis.cutover_task_receipts ADD CONSTRAINT cutover_task_receipts_kind_check
		CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note'))`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "cutover checkpoint receipt constraint") {
		t.Fatalf("startup audit accepted the SQL 039 receipt types on SQL 040: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check`)
	exec(`ALTER TABLE mantis.cutover_task_receipts ADD CONSTRAINT cutover_task_receipts_kind_check
		CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note','save-checkpoint'))`)
	previous.scripts = a.scripts[:cutoverHeartbeatReceiptsVersion]
	heartbeatReceipts, err := previous.Migrate(ctx)
	if err != nil || heartbeatReceipts.Version != cutoverHeartbeatReceiptsVersion || len(heartbeatReceipts.Recorded) != 1 ||
		!slices.Equal(checkpointReceipts.History, heartbeatReceipts.History[:cutoverCheckpointReceiptsVersion]) {
		t.Fatalf("SQL 041 did not preserve the SQL 040 migration ledger: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check`)
	exec(`ALTER TABLE mantis.cutover_task_receipts ADD CONSTRAINT cutover_task_receipts_kind_check
		CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note','save-checkpoint'))`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "cutover heartbeat receipt constraint") {
		t.Fatalf("startup audit accepted the SQL 040 receipt types on SQL 041: %v", err)
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check`)
	exec(`ALTER TABLE mantis.cutover_task_receipts ADD CONSTRAINT cutover_task_receipts_kind_check
		CHECK (kind IN ('create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task',
			'add-task-note','save-checkpoint','heartbeat-task'))`)
	for _, drift := range []struct {
		name  string
		kinds string
	}{
		{"extra receipt kind", `'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note','save-checkpoint','heartbeat-task','unsupported-task'`},
		{"missing older receipt kind", `'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','add-task-note','save-checkpoint','heartbeat-task'`},
	} {
		exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check,
			ADD CONSTRAINT cutover_task_receipts_kind_check CHECK (kind IN (` + drift.kinds + `))`)
		if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "cutover heartbeat receipt constraint") {
			t.Fatalf("startup audit accepted %s with the SQL 041 ledger unchanged: %v", drift.name, err)
		}
	}
	exec(`ALTER TABLE mantis.cutover_task_receipts DROP CONSTRAINT cutover_task_receipts_kind_check,
		ADD CONSTRAINT cutover_task_receipts_kind_check CHECK (kind IN (
			'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task',
			'add-task-note','save-checkpoint','heartbeat-task'))`)
	exec(`ALTER TABLE mantis.rule_bindings DROP CONSTRAINT legacy_rule_binding_revision_fk`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "legacy rule keys or references") {
		t.Fatalf("startup audit accepted a missing rule version reference: %v", err)
	}
	exec(`ALTER TABLE mantis.rule_bindings ADD CONSTRAINT legacy_rule_binding_revision_fk
		FOREIGN KEY (tenant_id,slug,version) REFERENCES mantis.rules(tenant_id,slug,version)`)
	exec(`ALTER TABLE mantis.task_checkpoints DISABLE TRIGGER task_checkpoint_history`)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "checkpoint history key or trigger") {
		t.Fatalf("startup audit accepted disabled checkpoint history: %v", err)
	}
	exec(`ALTER TABLE mantis.task_checkpoints ENABLE TRIGGER task_checkpoint_history`)
	if _, err := b.Audit(ctx); err != nil {
		t.Fatalf("restored checkpoint trigger did not pass audit: %v", err)
	}
	currentSchema, err := a.Migrate(ctx)
	if err != nil || currentSchema.Version != latestSchemaVersion ||
		!slices.Equal(heartbeatReceipts.History, currentSchema.History[:cutoverHeartbeatReceiptsVersion]) {
		t.Fatalf("current schema did not preserve the SQL 041 migration ledger: %v", err)
	}
	var previousRevision int
	if err := db.QueryRow(ctx, `SELECT submission_revision FROM mantis.tasks
		WHERE tenant_id='team' AND project_id='demo' AND id='existing-review'`).Scan(&previousRevision); err != nil || previousRevision != 1 {
		t.Fatalf("upgrade did not retain the existing submission: %d %v", previousRevision, err)
	}
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	preUpgradeTask := storage.TaskAccess{ProjectKey: key, TaskID: "existing-lease", Credential: bearerA}
	checkpoint, err := b.ReadRuntimeLatestCheckpoint(ctx, preUpgradeTask)
	if err != nil || checkpoint.Version != 1 || checkpoint.Author != "a" || !checkpoint.SavedAt.Equal(oldSavedAt) ||
		checkpoint.Snapshot.NextStep != "Preserve the SQL 014 checkpoint" {
		t.Fatalf("SQL 015 backfill changed the previous checkpoint: %+v %v", checkpoint, err)
	}
	// Preserve history for an already-running SQL 014 process using the unchanged upsert.
	exec(`INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
		VALUES ('team','demo','existing-lease','a','{"next_step":"Resume after upgrade","branch":"dev","commit":"after-upgrade"}',clock_timestamp())
		ON CONFLICT(tenant_id,project_id,task_id) DO UPDATE SET author_id=excluded.author_id,payload=excluded.payload,saved_at=excluded.saved_at`)
	history, err := b.ListRuntimeCheckpointHistory(ctx, preUpgradeTask, 0, 3)
	if err != nil || len(history) != 2 || history[0].Version != 2 || history[0].Commit != "after-upgrade" ||
		history[1].Version != 1 || history[1].Commit != "before-upgrade" || !history[1].SavedAt.Equal(oldSavedAt) {
		t.Fatalf("old writer lost history after upgrade: %+v %v", history, err)
	}
	task := storage.TaskAccess{ProjectKey: key, TaskID: "first", Credential: bearerA}
	original, err := a.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.TaskID, Credential: task.Credential, RequestID: "initial"})
	if err != nil || original == nil {
		t.Fatalf("claim fixture: %v", err)
	}
	first, second := a.TaskLeases(), b.TaskLeases()
	oldLease, err := second.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: "existing-lease", Credential: bearerA},
		LeaseGeneration: 3, ClaimToken: existingToken,
	}})
	if err != nil || oldLease == nil || oldLease.Attempt != 2 || oldLease.LeaseGeneration != 3 || oldLease.Version != 4 ||
		oldLease.Checkpoint == nil || oldLease.Checkpoint.Snapshot.Commit != "after-upgrade" {
		t.Fatalf("upgrade did not retain SQL 003 lease: %v", err)
	}
	active := storage.ActiveTaskLease{TaskAccess: task, LeaseGeneration: original.LeaseGeneration, ClaimToken: original.Token}
	t.Run("heartbeat returns lease, progress and checkpoint in one renewal batch", func(t *testing.T) {
		tracer := &runtimeQueryCount{}
		configuration := a.pool.Config()
		configuration.ConnConfig.Tracer = tracer
		pool, err := pgxpool.NewWithConfig(ctx, configuration)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		traced := &Schema{pool: pool}
		const credential = "fixture-heartbeat-detail-agent-token"
		exec(`INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES ('team','heartbeat-detail','done');
			INSERT INTO mantis.agents(tenant_id,id,name,home_project) VALUES ('team','detail-agent','Detail','heartbeat-detail');
			INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope) VALUES ('team','heartbeat-detail','detail-agent','write');`)
		exec(`INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at,project_id)
			VALUES ('team','detail-agent','detail-agent',$1,clock_timestamp()+interval '1 hour','heartbeat-detail')`, credentialDigest(credential))
		exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status,
			version,attempt,lease_generation,holder_id,claim_digest,lease_until) VALUES
			('team','heartbeat-detail','detail-task','work','1','Detail task','1','manual',1,'doing',4,2,3,'detail-agent',$1,
			clock_timestamp()+interval '5 minutes')`, credentialDigest(existingToken))
		exec(`INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
			VALUES ('team','heartbeat-detail','detail-task','detail-agent','{"next_step":"Resume work","commit":"detail-fixture"}',clock_timestamp())`)
		exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
			VALUES ('team','heartbeat-detail','prerequisite','work','2','Prerequisite','2','manual',2,'done');
			INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id)
			VALUES ('team','heartbeat-detail','detail-task','prerequisite');`)
		input := storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
			TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: "team", Project: "heartbeat-detail"},
				TaskID: "detail-task", Credential: credential},
			LeaseGeneration: 3, ClaimToken: existingToken,
		}, Progress: "renew and confirm progress"}
		detail, err := traced.HeartbeatTaskDetail(ctx, input)
		if err != nil || detail.ID != input.TaskID || detail.Holder != "detail-agent" || detail.Status != "doing" ||
			detail.Attempt != 2 || detail.Generation != 3 || detail.LeaseUntil == nil ||
			detail.Checkpoint == nil || detail.Checkpoint.Snapshot.Commit != "detail-fixture" ||
			len(detail.Notes) != 1 || detail.Notes[0].Body != input.Progress ||
			len(detail.Dependencies) != 1 || detail.Dependencies[0].ID != "prerequisite" ||
			detail.Dependencies[0].Key != "2" || !detail.Dependencies[0].Satisfied {
			t.Fatalf("renewal did not return the committed task detail: %+v (%v)", detail, err)
		}
		if queries := tracer.count.Load(); queries != 3 {
			t.Fatalf("heartbeat task detail used %d database operations, expected three including begin and commit", queries)
		}
		again, err := traced.HeartbeatTaskDetail(ctx, input)
		if err != nil || again.LeaseUntil == nil || again.LeaseUntil.Before(*detail.LeaseUntil) ||
			len(again.Notes) != 1 || again.Notes[0].ID != detail.Notes[0].ID {
			t.Fatalf("repeat heartbeat did not keep the renewal and progress throttle: %+v (%v)", again, err)
		}
		reloaded, err := traced.ReadRuntimeTaskDetail(ctx, input.TaskAccess)
		if err != nil || !reflect.DeepEqual(reloaded, again) {
			t.Fatalf("claim projection lost task details, notes, dependencies, or checkpoint: %+v (%v)", reloaded, err)
		}
		checkpoint := storage.RuntimeTaskCheckpoint{ActiveTaskLease: input.ActiveTaskLease,
			Snapshot:  storage.TaskSnapshot{NextStep: "Resume keyed checkpoint", Commit: "keyed-checkpoint"},
			RequestID: "keyed-checkpoint", InputSHA256: credentialDigest("checkpoint-fingerprint")}
		tracer.count.Store(0)
		saved, err := traced.SaveRuntimeTaskCheckpoint(ctx, checkpoint)
		if err != nil || saved.Checkpoint == nil || saved.Checkpoint.Snapshot.Commit != "keyed-checkpoint" ||
			saved.LeaseUntil == nil || saved.LeaseUntil.Before(*again.LeaseUntil) {
			t.Fatalf("keyed checkpoint did not save the active lease and snapshot: %v", err)
		}
		if operations := tracer.count.Load(); operations != 5 {
			t.Errorf("fresh keyed checkpoint used %d driver operations, want five", operations)
		}
		recovered, err := b.SaveRuntimeTaskCheckpoint(ctx, checkpoint)
		if err != nil || recovered.Checkpoint == nil || !reflect.DeepEqual(recovered.Checkpoint, saved.Checkpoint) ||
			recovered.LeaseUntil == nil || !recovered.LeaseUntil.Equal(*saved.LeaseUntil) {
			t.Fatalf("keyed checkpoint did not return the committed receipt: %v", err)
		}
		// Age the previous progress entry outside the throttling window.
		exec(`UPDATE mantis.task_notes SET created_at=clock_timestamp()-interval '2 hours'
			WHERE tenant_id='team' AND project_id='heartbeat-detail' AND kind='progress'`)
		heartbeat := storage.RuntimeTaskHeartbeat{TaskHeartbeat: input,
			RequestID: "keyed-heartbeat", InputSHA256: credentialDigest("heartbeat-fingerprint")}
		heartbeat.Progress, heartbeat.Machine, heartbeat.Model = "Keyed progress", "fixture-host", "fixture-model"
		tracer.count.Store(0)
		renewed, err := traced.HeartbeatRuntimeTask(ctx, heartbeat)
		if err != nil || len(renewed.Notes) != 2 || renewed.Notes[1].Body != heartbeat.Progress ||
			renewed.LeaseUntil == nil || renewed.LeaseUntil.Before(*saved.LeaseUntil) {
			t.Fatalf("keyed heartbeat did not save one progress note: %+v (%v)", renewed.Notes, err)
		}
		if operations := tracer.count.Load(); operations != 5 {
			t.Errorf("fresh keyed heartbeat used %d driver operations, want five", operations)
		}
		replayed, err := b.HeartbeatRuntimeTask(ctx, heartbeat)
		if err != nil || len(replayed.Notes) != 2 || !replayed.LeaseUntil.Equal(*renewed.LeaseUntil) {
			t.Fatalf("keyed heartbeat did not return the committed receipt: %v", err)
		}
		heartbeat.RequestID = "keyed-heartbeat-throttled"
		limited, err := b.HeartbeatRuntimeTask(ctx, heartbeat)
		if err != nil || len(limited.Notes) != 2 || limited.LeaseUntil == nil {
			t.Fatalf("new keyed heartbeat bypassed progress throttle: %v", err)
		}
		staleCheckpoint := checkpoint
		staleCheckpoint.RequestID, staleCheckpoint.LeaseGeneration = "stale-checkpoint", checkpoint.LeaseGeneration-1
		_, err = b.SaveRuntimeTaskCheckpoint(ctx, staleCheckpoint)
		assertPostgresReviewFault(t, err, "LEASE_LOST")
		staleHeartbeat := heartbeat
		staleHeartbeat.RequestID, staleHeartbeat.LeaseGeneration = "stale-heartbeat", heartbeat.LeaseGeneration-1
		_, err = b.HeartbeatRuntimeTask(ctx, staleHeartbeat)
		assertPostgresReviewFault(t, err, "LEASE_LOST")
		after, err := b.ReadRuntimeTask(ctx, input.TaskAccess)
		if err != nil || !reflect.DeepEqual(after, limited) {
			t.Fatalf("stale writes changed the last committed task view: %v", err)
		}
		t.Log("fresh keyed checkpoint and progress heartbeat each used five driver operations")
		// The unkeyed path must commit in two batches and preserve its lease
		// fences even when the command completion has already been dispatched.
		tracer.count.Store(0)
		original, err := traced.TaskLeases().SaveCheckpoint(ctx, input.ActiveTaskLease,
			storage.TaskSnapshot{NextStep: "Verified batched commit"})
		if err != nil || original.Checkpoint == nil || original.Checkpoint.Snapshot.NextStep != "Verified batched commit" {
			t.Fatalf("unkeyed batched checkpoint changed the result: %v", err)
		}
		if operations := tracer.count.Load(); operations != 2 {
			t.Errorf("unkeyed checkpoint used %d driver operations, want two", operations)
		}
		snapshotCount := func() int {
			t.Helper()
			var count int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
				WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='snapshot_saved'`,
				input.Tenant, input.Project, input.TaskID).Scan(&count); err != nil {
				t.Fatal(err)
			}
			return count
		}
		previousCount := snapshotCount()
		exec(`ALTER TABLE mantis.project_events ADD CONSTRAINT reject_pipelined_checkpoint
			CHECK (project_id <> 'heartbeat-detail' OR kind <> 'snapshot_saved') NOT VALID`)
		_, err = b.TaskLeases().SaveCheckpoint(ctx, input.ActiveTaskLease,
			storage.TaskSnapshot{NextStep: "The entire rejected write must roll back"})
		var rejected *pgconn.PgError
		if !errors.As(err, &rejected) || rejected.ConstraintName != "reject_pipelined_checkpoint" {
			t.Fatalf("checkpoint did not return the statement error: %v", err)
		}
		exec(`ALTER TABLE mantis.project_events DROP CONSTRAINT reject_pipelined_checkpoint`)
		kept, err := b.ReadRuntimeTask(ctx, input.TaskAccess)
		if err != nil || kept.Checkpoint == nil || !reflect.DeepEqual(kept.Checkpoint.Snapshot, original.Checkpoint.Snapshot) ||
			!kept.LeaseUntil.Equal(original.LeaseUntil) || snapshotCount() != previousCount {
			t.Fatalf("rejected checkpoint left task, lease or event changes: %v", err)
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		agent, expiry, err := lockClaimActor(ctx, tx, input.ProjectKey, credentialDigest(credential))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := encodeCheckpoint(storage.TaskSnapshot{NextStep: "Commit reply was lost"})
		if err != nil {
			t.Fatal(err)
		}
		lost, err := commitCheckpointBatch(ctx, taskCommitReplyLoss{Tx: tx}, input.ActiveTaskLease, agent, expiry, payload)
		if !errors.Is(err, errUnknownTaskCommit) || lost != nil {
			t.Fatalf("lost commit had an unverified success or definitive failure: %v", err)
		}
		final, err := b.ReadRuntimeTask(ctx, input.TaskAccess)
		if err != nil || final.Checkpoint == nil || final.Checkpoint.Snapshot.NextStep != "Commit reply was lost" ||
			snapshotCount() != previousCount+1 {
			t.Fatalf("lost response did not leave exactly one committed checkpoint: %v", err)
		}
		t.Run("heartbeat projection errors roll back renewal", func(t *testing.T) {
			exec(`UPDATE mantis.task_checkpoints SET payload='{"next_step":42}'::jsonb
				WHERE tenant_id='team' AND project_id='heartbeat-detail' AND task_id='detail-task'`)
			bad := input
			bad.Machine = "uncommitted-fixture-machine"
			detail, err := traced.HeartbeatTaskDetail(ctx, bad)
			var malformed *json.UnmarshalTypeError
			if detail.ID != "" || !errors.As(err, &malformed) {
				t.Fatalf("expected a checkpoint decode error before commit: %v", err)
			}
			keyed := heartbeat
			keyed.RequestID, keyed.Machine = "failed-heartbeat-projection", bad.Machine
			result, err := traced.HeartbeatRuntimeTask(ctx, keyed)
			if result.ID != "" || !errors.As(err, &malformed) {
				t.Fatalf("expected a checkpoint decode error before keyed commit: %v", err)
			}
			var receipts int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.command_receipts
				WHERE tenant_id='team' AND project_id='heartbeat-detail' AND request_id=$1`, keyed.RequestID).
				Scan(&receipts); err != nil || receipts != 0 {
				t.Fatalf("failed keyed projection published %d receipts: %v", receipts, err)
			}
			var leaseUntil time.Time
			var machine string
			if err := db.QueryRow(ctx, `SELECT t.lease_until, p.machine FROM mantis.tasks t
				JOIN mantis.agent_presence p ON (p.tenant_id,p.agent_id)=(t.tenant_id,t.holder_id)
				WHERE t.tenant_id='team' AND t.project_id='heartbeat-detail' AND t.id='detail-task'`).
				Scan(&leaseUntil, &machine); err != nil || !leaseUntil.Equal(*final.LeaseUntil) || machine != heartbeat.Machine {
				t.Fatalf("failed projection changed the lease or presence: %v", err)
			}
			payload, err := encodeCheckpoint(final.Checkpoint.Snapshot)
			if err != nil {
				t.Fatal(err)
			}
			exec(`UPDATE mantis.task_checkpoints SET payload=$1::jsonb
				WHERE tenant_id='team' AND project_id='heartbeat-detail' AND task_id='detail-task'`, string(payload))
		})

		again = final
		exec(`UPDATE mantis.agent_tokens SET independent=true,permission_policy=$1
			WHERE tenant_id='team' AND token_id='detail-agent'`, `[{"resource":"task","resource_id":"detail-task","action":"heartbeat","channel":"both"}]`)
		_, err = traced.ReadRuntimeTaskDetail(ctx, input.TaskAccess)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		denied, err := traced.HeartbeatTaskDetail(ctx, input)
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != "FORBIDDEN" || denied.ID != "" {
			t.Fatalf("a heartbeat-only credential read task content: %+v (%v)", denied, err)
		}
		var unchanged time.Time
		err = db.QueryRow(ctx, `SELECT lease_until FROM mantis.tasks
			WHERE tenant_id='team' AND project_id='heartbeat-detail' AND id='detail-task'`).Scan(&unchanged)
		if err != nil || !unchanged.Equal(*again.LeaseUntil) {
			t.Fatalf("rejected detail request changed lease: %v (%v)", unchanged, err)
		}
		input.Progress = ""
		ticket, err := traced.TaskLeases().Heartbeat(ctx, input)
		if err != nil || ticket == nil || ticket.LeaseUntil.Before(*again.LeaseUntil) {
			t.Fatalf("heartbeat-only credential could not renew the lease: %+v (%v)", ticket, err)
		}
		t.Run("checkpoint detail reads after commit in two driver operations", func(t *testing.T) {
			exec(`UPDATE mantis.agent_tokens SET independent=false,permission_policy=''
				WHERE tenant_id='team' AND token_id='detail-agent'`)
			tracer.count.Store(0)
			protected := storage.TaskSnapshot{NextStep: "Read back after commit"}
			projected, saved, err := traced.SaveCheckpointAndReadTask(ctx, input.ActiveTaskLease, protected)
			if err != nil || saved == nil || projected.Checkpoint == nil || !reflect.DeepEqual(projected.Checkpoint, saved.Checkpoint) ||
				projected.Generation != saved.LeaseGeneration || len(projected.Dependencies) != 1 || len(projected.Notes) != 2 {
				t.Fatalf("checkpoint did not return the committed task view: %+v (%v)", projected, err)
			}
			if operations := tracer.count.Load(); operations != 2 {
				t.Fatalf("checkpoint write and detail read used %d driver operations, want two", operations)
			}
			exec(`UPDATE mantis.agent_tokens SET independent=true,permission_policy=$1
				WHERE tenant_id='team' AND token_id='detail-agent'`, `[{"resource":"task","resource_id":"detail-task","action":"snapshot","channel":"both"}]`)
			before := snapshotCount()
			expected := storage.TaskSnapshot{NextStep: "Committed even when detail is forbidden"}
			hidden, lease, err := traced.SaveCheckpointAndReadTask(ctx, input.ActiveTaskLease, expected)
			assertPostgresReviewFault(t, err, "FORBIDDEN")
			if hidden.ID != "" || lease != nil || snapshotCount() != before+1 {
				t.Fatalf("detail rejection exposed content or changed the checkpoint event count: %s", hidden.ID)
			}
			exec(`UPDATE mantis.agent_tokens SET independent=false,permission_policy=''
				WHERE tenant_id='team' AND token_id='detail-agent'`)
			current, err := b.ReadRuntimeTask(ctx, input.TaskAccess)
			if err != nil || current.Checkpoint == nil || current.Checkpoint.Snapshot.NextStep != expected.NextStep {
				t.Fatalf("detail rejection did not preserve the committed checkpoint: %v", err)
			}
		})
	})
	t.Run("ordinary heartbeat needs one authority query and one renewal batch", func(t *testing.T) {
		tracer := &runtimeQueryCount{}
		configuration := a.pool.Config()
		configuration.ConnConfig.Tracer = tracer
		pool, err := pgxpool.NewWithConfig(ctx, configuration)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		traced := &taskStore{pool: pool}
		renewed, err := traced.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: active, Machine: "heartbeat-fixture", Model: "fixture-model"})
		if err != nil || renewed == nil || renewed.LeaseGeneration != active.LeaseGeneration {
			t.Fatalf("plain heartbeat did not renew the original generation: %+v %v", renewed, err)
		}
		if queries := tracer.count.Load(); queries != 3 {
			t.Fatalf("plain heartbeat used %d database operations, expected three including begin and commit", queries)
		}
		var at time.Time
		var machine, model string
		if err := db.QueryRow(ctx, "SELECT last_heartbeat_at,machine,model FROM mantis.agent_presence WHERE tenant_id='team' AND agent_id='a'").
			Scan(&at, &machine, &model); err != nil || at.IsZero() || machine != "heartbeat-fixture" || model != "fixture-model" {
			t.Fatalf("plain heartbeat failed to update presence: %q %q %v", machine, model, err)
		}
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		var expired time.Time
		if err := tx.QueryRow(ctx, `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
			WHERE tenant_id='team' AND project_id='demo' AND id='existing-lease' RETURNING lease_until`).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		pending := make(chan error, 1)
		timing := &storage.PostgresHeartbeatTiming{}
		timed := storage.WithPostgresHeartbeatTiming(ctx, timing)
		go func() {
			_, err := traced.Heartbeat(timed, storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
				TaskAccess: preUpgradeTask, LeaseGeneration: 3, ClaimToken: existingToken}, Machine: "stale-machine", Model: "stale-model"})
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH heartbeat_lock_clock%FOR NO KEY UPDATE OF t%")
		if _, err := tx.Exec(ctx, "SELECT pg_sleep(0.06)"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var fault *storage.TaskClaimError
		if err := <-pending; !errors.As(err, &fault) || fault.Code != "LEASE_LOST" {
			t.Fatalf("plain heartbeat renewed a lease that expired while it waited: %v", err)
		}
		if !timing.ObservedLease || timing.LeaseLock < 55*time.Millisecond {
			t.Fatalf("database clock did not capture the held task lock: %v", timing.LeaseLock)
		}
		var unchanged bool
		if err := db.QueryRow(ctx, `SELECT t.lease_until=$1 AND p.last_heartbeat_at=$2 AND p.machine='heartbeat-fixture' AND p.model='fixture-model'
			FROM mantis.tasks t JOIN mantis.agent_presence p ON p.tenant_id=t.tenant_id AND p.agent_id=t.holder_id
			WHERE t.tenant_id='team' AND t.project_id='demo' AND t.id='existing-lease'`, expired, at).Scan(&unchanged); err != nil || !unchanged {
			t.Fatalf("rejected heartbeat changed the lease or presence record: %v", err)
		}
	})
	projectWrite, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = projectWrite.Rollback(context.Background()) }()
	if _, _, err := lockTaskProject(ctx, projectWrite, key); err != nil {
		t.Fatal(err)
	}
	unrelated, cancelUnrelated := context.WithTimeout(ctx, time.Second)
	current, err := b.ReadRuntimeTask(unrelated, task)
	if err != nil || current.Holder != "a" {
		cancelUnrelated()
		t.Fatalf("task details blocked behind an unrelated project write: %+v %v", current, err)
	}
	renewed, err := second.Heartbeat(unrelated, storage.TaskHeartbeat{ActiveTaskLease: active})
	cancelUnrelated()
	if err != nil || renewed.LeaseGeneration != active.LeaseGeneration {
		t.Fatalf("ordinary renewal blocked behind an unrelated project write: %+v %v", renewed, err)
	}
	if err := projectWrite.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	writeCounts := func(kind string, want int) {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, "SELECT count(*) FROM mantis.project_events WHERE tenant_id='team' AND project_id='demo' AND kind=$1", kind).Scan(&n); err != nil || n != want {
			t.Fatalf("kind %s count=%d want=%d: %v", kind, n, want, err)
		}
	}
	wantFault := func(err error, code string) {
		t.Helper()
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	t.Run("checkpoint rechecks lease after waiting on project lock", func(t *testing.T) {
		releasing, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = releasing.Rollback(context.Background()) }()
		if _, _, err := lockTaskProject(ctx, releasing, key); err != nil {
			t.Fatal(err)
		}
		if _, err := releasing.Exec(ctx, `UPDATE mantis.tasks SET status='blocked',holder_id=NULL,
			claim_digest=NULL,lease_until=NULL WHERE tenant_id='team' AND project_id='demo' AND id='existing-lease'`); err != nil {
			t.Fatal(err)
		}
		released := storage.ActiveTaskLease{TaskAccess: preUpgradeTask, LeaseGeneration: 3, ClaimToken: existingToken}
		result := make(chan error, 1)
		go func() {
			_, err := second.SaveCheckpoint(ctx, released, storage.TaskSnapshot{NextStep: "Stale renewal must never commit"})
			result <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "SELECT id FROM mantis.projects%FOR NO KEY UPDATE")
		if err := releasing.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var fault *storage.TaskClaimError
		if err := <-result; !errors.As(err, &fault) || fault.Code != "LEASE_LOST" {
			t.Fatalf("checkpoint accepted a released lease: %v", err)
		}
		versions, err := b.ListRuntimeCheckpointHistory(ctx, preUpgradeTask, 0, 3)
		if err != nil || len(versions) != 2 || versions[0].Commit != "after-upgrade" {
			t.Fatalf("stale renewal changed checkpoint history: %+v %v", versions, err)
		}
	})
	writeCounts("snapshot_saved", 0)
	t.Run("progress heartbeat rechecks expiry after the project lock", func(t *testing.T) {
		block, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = block.Rollback(context.Background()) }()
		if _, _, err := lockTaskProject(ctx, block, key); err != nil {
			t.Fatal(err)
		}
		var originalDeadline, expiredDeadline time.Time
		if err := block.QueryRow(ctx, `SELECT lease_until FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
			key.Tenant, key.Project, active.TaskID).Scan(&originalDeadline); err != nil {
			t.Fatal(err)
		}
		if err := block.QueryRow(ctx, `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3 RETURNING lease_until`, key.Tenant, key.Project, active.TaskID).
			Scan(&expiredDeadline); err != nil {
			t.Fatal(err)
		}
		waiting := make(chan error, 1)
		go func() {
			_, err := second.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: active, Progress: "Expired while waiting"})
			waiting <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "SELECT id FROM mantis.projects%FOR NO KEY UPDATE")
		if err := block.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `UPDATE mantis.tasks SET lease_until=$4 WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
				key.Tenant, key.Project, active.TaskID, originalDeadline); err != nil {
				t.Error(err)
			}
		})
		wantFault(<-waiting, "LEASE_LOST")
		var current time.Time
		if err := db.QueryRow(ctx, `SELECT lease_until FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
			key.Tenant, key.Project, active.TaskID).Scan(&current); err != nil || !current.Equal(expiredDeadline) {
			t.Fatalf("stale progress changed the expired lease: %v", err)
		}
		writeCounts("task_note_added", 0)
	})

	t.Run("rejected progress note rolls back renewal and presence", func(t *testing.T) {
		read := func() (lease, seen time.Time, machine, model string) {
			t.Helper()
			err := db.QueryRow(ctx, `SELECT t.lease_until,p.last_heartbeat_at,p.machine,p.model
				FROM mantis.tasks t JOIN mantis.agent_presence p ON (p.tenant_id,p.agent_id)=(t.tenant_id,t.holder_id)
				WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3`, key.Tenant, key.Project, active.TaskID).
				Scan(&lease, &seen, &machine, &model)
			if err != nil {
				t.Fatal(err)
			}
			return lease, seen, machine, model
		}
		leaseBefore, seenBefore, machineBefore, modelBefore := read()
		if _, err := db.Exec(ctx, `ALTER TABLE mantis.task_notes ADD CONSTRAINT fixture_reject_progress
			CHECK (kind <> 'progress') NOT VALID`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, "ALTER TABLE mantis.task_notes DROP CONSTRAINT fixture_reject_progress"); err != nil {
				t.Error(err)
			}
		})
		_, err := first.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: active,
			Machine: "rejected-machine", Model: "rejected-model", Progress: "Reject this progress note"})
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.ConstraintName != "fixture_reject_progress" {
			t.Fatalf("expected injected progress note failure: %v", err)
		}
		leaseAfter, seenAfter, machineAfter, modelAfter := read()
		if !leaseAfter.Equal(leaseBefore) || !seenAfter.Equal(seenBefore) ||
			machineAfter != machineBefore || modelAfter != modelBefore {
			t.Fatal("progress rejection changed the lease or Agent presence")
		}
		writeCounts("task_note_added", 0)
	})
	t.Run("progress heartbeat renews and publishes in one batch", func(t *testing.T) {
		for _, schema := range []*Schema{a, b} {
			tracer := &runtimeQueryCount{}
			configuration := schema.pool.Config()
			configuration.ConnConfig.Tracer = tracer
			pool, err := pgxpool.NewWithConfig(ctx, configuration)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			traced := &taskStore{pool: pool}
			result, err := traced.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: active,
				Machine: "mac-a", Model: "dev-model", Progress: "tests running"})
			if err != nil || result == nil || result.LeaseUntil.Before(original.LeaseUntil) ||
				result.Attempt != 1 || result.LeaseGeneration != original.LeaseGeneration {
				t.Fatalf("heartbeat did not extend original attempt: %v", err)
			}
			if queries := tracer.count.Load(); queries != 3 {
				t.Fatalf("progress heartbeat used %d database operations, expected three including begin and commit", queries)
			}
		}
		writeCounts("task_note_added", 1)
		t.Log("Two pools each used three database operations and published one progress event")
	})
	snapshot := storage.TaskSnapshot{NextStep: "rerun unit tests", Branch: "feature/refund", Commit: "fixture-commit"}
	_, err = first.SaveCheckpoint(ctx, active, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var machine, model string
	if err := db.QueryRow(ctx, "SELECT machine,model FROM mantis.agent_presence WHERE tenant_id='team' AND agent_id='a'").Scan(&machine, &model); err != nil ||
		machine != "mac-a" || model != "dev-model" {
		t.Fatalf("checkpoint changed Agent presence details: %q %q %v", machine, model, err)
	}
	ticket, err := second.PrepareResume(ctx, task, original.LeaseGeneration)
	if err != nil || ticket.Token == "" || ticket.ExpiresAt.Before(time.Now()) {
		t.Fatalf("resume ticket missing: %v", err)
	}
	t.Run("reports an interrupted commit before retrying the same ticket", func(t *testing.T) {
		// given
		if _, err := db.Exec(ctx, `CREATE FUNCTION mantis.fixture_interrupt_resume_commit() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
			CREATE CONSTRAINT TRIGGER fixture_interrupt_resume_commit AFTER UPDATE ON mantis.tasks
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (OLD.tenant_id='team' AND OLD.project_id='demo' AND OLD.id='first' AND OLD.lease_generation<>NEW.lease_generation)
			EXECUTE FUNCTION mantis.fixture_interrupt_resume_commit()`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `DROP TRIGGER fixture_interrupt_resume_commit ON mantis.tasks;
				DROP FUNCTION mantis.fixture_interrupt_resume_commit()`); err != nil {
				t.Error(err)
			}
		})

		// when
		lease, err := first.Resume(ctx, task, ticket.Token)

		// then
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || lease != nil {
			t.Fatalf("expected COMMIT_UNKNOWN without a recovery credential, got %v", err)
		}
		var events int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
			WHERE tenant_id='team' AND project_id='demo' AND kind='task_resumed'`).Scan(&events); err != nil || events != 0 {
			t.Fatalf("interrupted commit left %d recovery events: %v", events, err)
		}
	})
	type resumeOutcome struct {
		lease *storage.TaskLease
		err   error
	}
	start := make(chan struct{})
	results := make(chan resumeOutcome, 2)
	for _, api := range []storage.TaskLeases{first, second} {
		go func() {
			<-start
			lease, err := api.Resume(ctx, task, ticket.Token)
			results <- resumeOutcome{lease, err}
		}()
	}
	close(start)
	one, two := <-results, <-results
	rotated := one.lease
	if one.err != nil || rotated == nil || rotated.Token == original.Token || rotated.Attempt != 1 || rotated.LeaseGeneration != 2 ||
		rotated.Checkpoint == nil || rotated.Checkpoint.Author != "a" || rotated.Checkpoint.Snapshot.NextStep != snapshot.NextStep {
		t.Fatalf("rotated lease did not preserve original work: %v", one.err)
	}
	if two.err != nil || two.lease == nil || two.lease.Token != rotated.Token || two.lease.Version != rotated.Version {
		t.Fatalf("concurrent resume did not return the same rotated lease: %v", two.err)
	}
	_, err = second.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: active})
	wantFault(err, "LEASE_LOST")
	writeCounts("task_resumed", 1)

	exec("UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='team' AND project_id='demo' AND id='first'")
	// A point claim must still reap the named expired lease when its fast
	// eligibility lookup cannot find a ready task.
	recovery := storage.TaskClaimCommand{ProjectKey: key, TaskID: task.TaskID, Credential: bearerB}
	next, err := b.TaskClaims().Claim(ctx, recovery)
	if err != nil || next == nil || next.Attempt != 2 || next.LeaseGeneration != 3 ||
		next.Checkpoint == nil || next.Checkpoint.Snapshot.NextStep != snapshot.NextStep {
		t.Fatalf("successor lost checkpoint: %v", err)
	}
	writeCounts("lease_expired", 1)
	active.LeaseGeneration, active.ClaimToken = rotated.LeaseGeneration, rotated.Token
	_, err = first.SaveCheckpoint(ctx, active, storage.TaskSnapshot{NextStep: "stale overwrite"})
	wantFault(err, "LEASE_LOST")
	_, err = first.Resume(ctx, task, ticket.Token)
	wantFault(err, "LEASE_LOST")

	task.Credential = bearerB
	handoff := storage.TaskHandoff{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: task, LeaseGeneration: next.LeaseGeneration, ClaimToken: next.Token},
		ToStatus:        "review", Note: "Tests passed", ClaimNext: true, RequestID: "handoff-1",
	}
	exec(`INSERT INTO mantis.task_dispatch_occupancy(tenant_id,project_id,task_id,attempt)
		VALUES ('team','demo','first',2)`)
	_, err = first.Handoff(ctx, handoff)
	wantFault(err, "NOT_CLAIMABLE")
	writeCounts("task_handoff", 0)
	exec(`DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id='team' AND project_id='demo' AND task_id='first'`)
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_no_follows CHECK (kind<>'handoff-next')`)
	if _, err := second.Handoff(ctx, handoff); err == nil {
		t.Fatal("expected follow-up receipt failure")
	}
	var status, queued string
	var submission int
	err = db.QueryRow(ctx, `SELECT status,submission_revision,(SELECT status FROM mantis.tasks WHERE tenant_id='team' AND project_id='demo' AND id='second')
		FROM mantis.tasks WHERE tenant_id='team' AND project_id='demo' AND id='first'`).Scan(&status, &submission, &queued)
	if err != nil || status != "review" || submission != 1 || queued != "todo" {
		t.Fatalf("handoff and follow-up were not independently durable: %q %d %q %v", status, submission, queued, err)
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_no_follows`)
	sent, err := first.Handoff(ctx, handoff)
	if err != nil || sent.Next == nil || sent.Next.TaskID != "second" || sent.TaskID != "first" || sent.Status != "review" ||
		sent.Checkpoint == nil || sent.Checkpoint.Snapshot.NextStep != snapshot.NextStep {
		t.Fatalf("replay did not finish the original handoff: %v", err)
	}
	again, err := second.Handoff(ctx, handoff)
	if err != nil || again.Next == nil || again.Next.Token != sent.Next.Token || again.Version != sent.Version {
		t.Fatalf("follow-up issued more than one token: %v", err)
	}
	writeCounts("task_handoff", 1)
	handoff.Note = "different inputs"
	_, err = first.Handoff(ctx, handoff)
	wantFault(err, "CONFLICT")
	handoff.Note = "Tests passed"
	exec("UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='team' AND project_id='demo' AND id='second'")
	again, err = first.Handoff(ctx, handoff)
	if err != nil || again.Next != nil || !again.NextLeaseLost || again.Status != "review" {
		t.Fatalf("expired follow-up disclosed a stale lease: %v", err)
	}
	t.Run("cutover_pending_follow_up", func(t *testing.T) {
		imported := handoff
		imported.RequestID = "cutover-pending"
		imported.SQLiteInputSHA256 = credentialDigest("pending SQLite handoff fixture")
		exec(`INSERT INTO mantis.tasks(tenant_id, project_id, id, change_key, spec_key, title, fingerprint, source, position, priority, status)
			VALUES ('team','demo','pending-target','work','5','Pending continuation','fixture','manual',5,1000,'todo')`)
		const archive = `{"task":{"id":"first","project":"demo","status":"review"}}`
		exec(`INSERT INTO mantis.cutover_handoff_receipts(tenant_id,project_id,principal_id,request_id,fingerprint,body,next_state)
			VALUES ('team','demo','b','cutover-pending',$1,$2::jsonb,'pending')`, imported.SQLiteInputSHA256, archive)

		type reply struct {
			result storage.TaskHandoffResult
			err    error
		}
		replies := make(chan reply, 2)
		for _, api := range []storage.TaskLeases{first, second} {
			go func() {
				result, err := api.Handoff(ctx, imported)
				replies <- reply{result, err}
			}()
		}
		left, right := <-replies, <-replies
		for _, outcome := range []reply{left, right} {
			if outcome.err != nil || len(outcome.result.ImportedResponse) == 0 || outcome.result.Next == nil ||
				outcome.result.Next.TaskID != "pending-target" || outcome.result.Next.Attempt != 1 {
				t.Fatalf("imported pending handoff did not claim the eligible task: %v", outcome.err)
			}
		}
		if left.result.Next.Token != right.result.Next.Token {
			t.Fatal("concurrent imported handoff retries issued different leases")
		}
		writeCounts("task_handoff", 1)
	})
	exec("UPDATE mantis.agent_tokens SET revoked_at=clock_timestamp() WHERE tenant_id='team' AND token_id='b'")
	_, err = second.Handoff(ctx, handoff)
	wantFault(err, "UNAUTHORIZED")
	t.Run("review submission batch preserves MongoDB return provenance", func(t *testing.T) {
		verifyReviewHandoffBatch(t, ctx, db, a, b, key, bearerA)
	})
	t.Run("lease commands survive commit reply loss", func(t *testing.T) {
		verifyPostgresLeaseReadback(t, a, b)
	})
	t.Run("credential_commands_survive_commit_reply_loss", func(t *testing.T) {
		verifyPostgresCredentialReadback(t, a, b)
	})
	t.Run("registration_commands_survive_commit_reply_loss", func(t *testing.T) {
		verifyPostgresRegistrationReadback(t, a, b)
	})
	t.Run("rule_sets_survive_commit_reply_loss", func(t *testing.T) {
		verifyPostgresRuleSetReadback(t, a, b)
	})
	t.Run("rule_management_survives_commit_reply_loss", func(t *testing.T) {
		verifyPostgresRuleManagementReadback(t, a, b)
	})
	t.Run("legacy_rules_and_sync_survive_commit_reply_loss", func(t *testing.T) {
		verifyPostgresLegacyRuleSyncReadback(t, a, b)
	})
	t.Run("task_creation_survives_commit_reply_loss", func(t *testing.T) {
		verifyPostgresTaskCreationReadback(t, a, b)
	})
}

// Drop the driver's acknowledgement after PostgreSQL has actually committed.
type taskCommitReplyLoss struct {
	pgx.Tx
	afterCommit func()
}

func (t taskCommitReplyLoss) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return taskCommitResultLoss{BatchResults: t.Tx.SendBatch(ctx, batch), afterCommit: t.afterCommit}
}

type taskCommitResultLoss struct {
	pgx.BatchResults
	afterCommit func()
}

func (r taskCommitResultLoss) Exec() (pgconn.CommandTag, error) {
	tag, err := r.BatchResults.Exec()
	if err == nil && tag.String() == "COMMIT" {
		if r.afterCommit != nil {
			r.afterCommit()
		}
		return pgconn.CommandTag{}, io.ErrUnexpectedEOF
	}
	return tag, err
}
