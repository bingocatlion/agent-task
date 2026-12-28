// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaFamilyMySQLAuthorityCommandInputs(t *testing.T) {
	var out bytes.Buffer
	db := executionDatabase{driver: "scylladb", mysqlReverseWriter: "disposable"}
	if err := db.administer(t.Context(), verifyScyllaCutoverFamilyMySQLACL, &out); err == nil ||
		!strings.Contains(err.Error(), "only dedicated MySQL verifier credentials") || out.Len() != 0 {
		t.Fatal("authority verification accepted staging credentials")
	}
	db.mysqlReverseWriter = ""
	t.Setenv(scyllaCutoverFamilyArchivePath, "")
	if err := db.administer(t.Context(), verifyScyllaCutoverFamilyMySQLACL, &out); err == nil ||
		!strings.Contains(err.Error(), scyllaCutoverFamilyArchivePath) || out.Len() != 0 {
		t.Fatal("authority verification accepted a missing archive path")
	}
}

func TestScyllaFamilyMySQLAuthorityOnIsolatedCandidate(t *testing.T) {
	const setting = "MANTIS_EXECUTION_TEST_SCYLLA_FAMILY_AUTHORITY_MYSQL_DSN"
	dsn := os.Getenv(setting)
	if dsn == "" {
		t.Skip("requires a separate disposable MySQL 8.4 candidate")
	}
	f := prepareScyllaReverseCandidateBootstrap(t, dsn, "")
	f.exec(t, "GRANT SHOW DATABASES ON *.* TO 'reverse_e2e_reader'@'%'")
	f.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	f.exec(t, `INSERT INTO users (id,login_name,platform_role,created_at,updated_at)
		VALUES (71001,'return-owner','admin',UTC_TIMESTAMP(),UTC_TIMESTAMP()),
		       (71002,'return-member','',UTC_TIMESTAMP(),UTC_TIMESTAMP())`)
	f.exec(t, `INSERT INTO projects (id,owner_user_id,payload,created_at,updated_at)
		VALUES ('family-return',71001,'{"id":"family-return","archivedBy":71001,"archivedAt":"2026-07-01T01:02:03Z"}',UTC_TIMESTAMP(),UTC_TIMESTAMP())`)
	f.exec(t, `INSERT INTO project_members (project_id,user_id,role,created_at)
		VALUES ('family-return',71002,'viewer',UTC_TIMESTAMP())`)
	when := time.Date(2026, 7, 1, 1, 2, 3, 0, time.UTC)
	workflow := domain.WorkflowDefinition{ID: "family-flow", ProjectID: "family-return", Version: 1, Revision: 2,
		PublishedRevision: 2, Status: "published", Name: "Approved workflow", CreatedAt: when, UpdatedAt: when,
		Nodes: []domain.WorkflowNode{{ID: "approved-shell", Type: "script", ScriptLanguage: "shell", Script: "printf approved"}},
		Edges: []domain.WorkflowEdge{}}
	seedMySQLFamilyWorkflowRevision(t, f, workflow)
	head := workflow
	head.Version, head.Revision, head.PublishedRevision, head.UpdatedAt = 2, 3, 3, when.Add(time.Minute)
	head.Description = "Later release"
	headPayload, err := json.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.admin, `INSERT INTO workflows (id, name, version, revision, status, payload, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?)`, head.ID, head.Name, head.Version, head.Revision, head.Status, headPayload, head.CreatedAt, head.UpdatedAt)
	expected := executionstorage.ScyllaMySQLFamilyDependencies{
		Projects: []executionstorage.ScyllaMySQLFamilyProject{{ID: "family-return", OwnerID: 71001,
			Members: []domain.ProjectMember{{UserID: 71002, Role: domain.ProjectRoleViewer}}, ArchivedAt: &when, ArchivedBy: 71001}},
		Accounts: []executionstorage.ScyllaMySQLFamilyAccount{
			{ID: 71001, CanonicalName: "return-owner", PlatformRole: "admin", State: "active"},
			{ID: 71002, CanonicalName: "return-member", State: "active"},
		},
	}
	digest, err := expected.Digest()
	if err != nil {
		t.Fatal(err)
	}
	read := func(target executionstorage.MySQLReverseCandidate, dependency string) (executionstorage.ScyllaMySQLFamilyAuthorityReceipt, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		reader := openReverseCandidateFixture(t, f.readerDSN)
		defer reader.Close()
		return executionstorage.VerifyScyllaMySQLFamilyAuthority(t.Context(), reader, target,
			strings.Repeat("a", 64), strings.Repeat("b", 64), dependency, expected, []domain.WorkflowDefinition{workflow})
	}
	mustRefuse := func(target executionstorage.MySQLReverseCandidate, dependency, reason string) {
		t.Helper()
		if got, err := read(target, dependency); err == nil || !strings.Contains(err.Error(), reason) ||
			got != (executionstorage.ScyllaMySQLFamilyAuthorityReceipt{}) {
			t.Fatalf("authority preview did not refuse %s: %v", reason, err)
		}
	}
	first, err := read(f.binding, digest)
	if err != nil || first.Kind != "scylladb-mysql-cutover-family-authority" || first.Projects != 1 ||
		first.Accounts != 2 || first.DependencySHA256 != digest || len(first.CandidateIdentitySHA256) != 64 ||
		first.WorkflowRevisions != 1 || len(first.WorkflowsSHA256) != 64 {
		t.Fatalf("MySQL target preflight did not verify exact account and project authority: %v", err)
	}
	wrong := f.binding
	wrong.ServerUUID = "fedcba98-7654-3210-aaaa-040302010000"
	mustRefuse(wrong, digest, "server, database, or operation account")
	mustRefuse(f.binding, strings.Repeat("0", 64), "verified archive dependency digest")

	f.exec(t, "UPDATE project_members SET role='maintainer' WHERE user_id=71002")
	mustRefuse(f.binding, digest, "member role differs")
	f.exec(t, "UPDATE project_members SET role='viewer' WHERE user_id=71002")
	f.exec(t, "UPDATE users SET platform_role='admin' WHERE id=71002")
	mustRefuse(f.binding, digest, "account identity or platform role differs")
	f.exec(t, "UPDATE users SET platform_role='' WHERE id=71002")
	f.exec(t, `UPDATE projects SET payload=JSON_SET(payload,'$.archivedBy',71002) WHERE id='family-return'`)
	mustRefuse(f.binding, digest, "archive history differs")
	f.exec(t, `UPDATE projects SET payload=JSON_SET(payload,'$.archivedBy',71001) WHERE id='family-return'`)
	f.exec(t, `UPDATE definition_revisions SET payload=JSON_SET(payload,'$.payload.description','drift') WHERE entity_id='family-flow'`)
	mustRefuse(f.binding, digest, "workflow revision differs")
	f.exec(t, `UPDATE definition_revisions SET payload=JSON_SET(payload,'$.payload.description','') WHERE entity_id='family-flow'`)
	f.exec(t, "DELETE FROM definition_revisions WHERE entity_id='family-flow'")
	mustRefuse(f.binding, digest, "workflow revision differs")
	seedMySQLFamilyWorkflowRevision(t, f, workflow)
	again, err := read(f.binding, digest)
	if err != nil || again != first {
		t.Fatalf("replayed authority preflight changed the exact receipt: %v", err)
	}
	t.Log("SCYLLA_FAMILY_MYSQL_AUTHORITY verified reader-only exact replay and refusal of mismatched identity, roster, login privilege and archive history")
}

const scyllaFamilyArchiveMySQLFixtureDSN = "MANTIS_EXECUTION_TEST_SCYLLA_FAMILY_ARCHIVE_MYSQL_DSN"

func testScyllaFamilyArchiveMySQLAuthority(t *testing.T, binary, dsn, originalUUID, path string,
	archiveReceipt scyllaCutoverFamilyArchiveReceipt, dependencySHA string,
) {
	t.Helper()
	var dependencies executionstorage.ScyllaMySQLFamilyDependencies
	var workflows []domain.WorkflowDefinition
	if err := visitApprovedScyllaFamilyArchive(path, archiveReceipt.PlanSHA256, archiveReceipt.ArchiveSHA256,
		func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			if archive.Dependencies != nil {
				dependencies = *archive.Dependencies
			}
			var err error
			workflows, err = archive.MySQLFamilyWorkflowRevisions(archiveReceipt.PlanSHA256)
			return err
		}); err != nil || len(dependencies.Accounts) == 0 || len(dependencies.Projects) == 0 {
		t.Fatalf("family archive must retain source-authorized SQL dependencies: %v", err)
	}
	f := prepareScyllaReverseCandidateBootstrap(t, dsn, originalUUID)
	f.exec(t, "GRANT SHOW DATABASES ON *.* TO 'reverse_e2e_reader'@'%'")
	f.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	for _, account := range dependencies.Accounts {
		if account.State != "active" {
			t.Fatal("disposable family should only reference active source accounts")
		}
		mysqlExecFixture(t, f.admin, `INSERT INTO users (id,login_name,platform_role,created_at,updated_at)
			VALUES (?,?,?,UTC_TIMESTAMP(),UTC_TIMESTAMP())`, account.ID, account.CanonicalName, account.PlatformRole)
	}
	for _, project := range dependencies.Projects {
		payload, err := json.Marshal(domain.Project{ID: project.ID, ArchivedAt: project.ArchivedAt, ArchivedBy: project.ArchivedBy})
		if err != nil {
			t.Fatal(err)
		}
		mysqlExecFixture(t, f.admin, `INSERT INTO projects (id,owner_user_id,payload,created_at,updated_at)
			VALUES (?,?,?,UTC_TIMESTAMP(),UTC_TIMESTAMP())`, project.ID, project.OwnerID, payload)
		for _, member := range project.Members {
			mysqlExecFixture(t, f.admin, `INSERT INTO project_members (project_id,user_id,role,created_at)
				VALUES (?,?,?,UTC_TIMESTAMP())`, project.ID, member.UserID, member.Role)
		}
	}
	if len(workflows) < 2 {
		t.Fatal("archive did not bind the root and child workflow revisions")
	}
	for _, workflow := range workflows {
		seedMySQLFamilyWorkflowRevision(t, f, workflow)
	}
	run := func() ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		cmd := exec.CommandContext(t.Context(), binary, "-db-driver=scylladb", "-db-action="+verifyScyllaCutoverFamilyMySQLACL,
			"-db-reverse-candidate-server-uuid="+f.binding.ServerUUID, "-db-reverse-candidate-database="+f.binding.Database,
			"-db-reverse-candidate-writer-account="+f.binding.WriterAccount, "-db-reverse-candidate-reader-account="+f.binding.ReaderAccount)
		cmd.Dir = filepath.Dir(path)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), reverseMySQLReaderEnv + "=" + f.readerDSN,
			scyllaCutoverFamilyArchivePath + "=" + path, scyllaCutoverFamilyPlanDigest + "=" + archiveReceipt.PlanSHA256,
			scyllaCutoverFamilyArchiveDigest + "=" + archiveReceipt.ArchiveSHA256}
		return cmd.CombinedOutput()
	}
	raw, err := run()
	if err != nil {
		const mismatch = "MySQL family candidate workflow revision differs from the approved archive"
		for _, reason := range []string{"head metadata", "head scope", "head definition", "history metadata", "history definition", "duplicate history", "no exact head or history"} {
			if bytes.Contains(raw, []byte(mismatch+": "+reason)) {
				t.Fatalf("family MySQL workflow readback mismatch: %s", reason)
			}
		}
	}
	var receipt executionstorage.ScyllaMySQLFamilyAuthorityReceipt
	if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.Kind != "scylladb-mysql-cutover-family-authority" ||
		receipt.PlanSHA256 != archiveReceipt.PlanSHA256 || receipt.DependencySHA256 != dependencySHA ||
		receipt.ArchiveSHA256 != archiveReceipt.ArchiveSHA256 || len(receipt.CandidateIdentitySHA256) != 64 ||
		receipt.Accounts != len(dependencies.Accounts) || receipt.Projects != len(dependencies.Projects) ||
		receipt.WorkflowRevisions != len(workflows) || len(receipt.WorkflowsSHA256) != 64 {
		t.Fatal("independent MySQL verifier did not reproduce the original archive authority")
	}
	first := dependencies.Accounts[0]
	otherRole := domain.PlatformRoleAdmin
	if first.PlatformRole == otherRole {
		otherRole = ""
	}
	mysqlExecFixture(t, f.admin, "UPDATE users SET platform_role=? WHERE id=?", otherRole, first.ID)
	if changed, err := run(); err == nil || !bytes.Contains(changed, []byte("account identity or platform role differs")) || json.Valid(changed) {
		t.Fatal("archive-bound command did not refuse changed MySQL authority without producing a receipt")
	}
	mysqlExecFixture(t, f.admin, "UPDATE users SET platform_role=? WHERE id=?", first.PlatformRole, first.ID)
	if replay, err := run(); err != nil || !bytes.Equal(replay, raw) {
		t.Fatal("independent MySQL replay did not preserve the original archive authority receipt")
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_AUTHORITY verified the exact ScyllaDB archive through an independent MySQL verifier")
}

func seedMySQLFamilyWorkflowRevision(t *testing.T, f reverseCandidateFixture, workflow domain.WorkflowDefinition) {
	t.Helper()
	definition, err := json.Marshal(workflow)
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("fixture-%s-%d-%d", workflow.ID, workflow.Version, workflow.Revision)
	payload, err := json.Marshal(domain.DefinitionRevision{ID: id, Kind: "workflow", EntityID: workflow.ID,
		Version: workflow.Version, Revision: workflow.Revision, Name: workflow.Name, Payload: definition, CreatedAt: workflow.UpdatedAt})
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.admin, `INSERT INTO definition_revisions (id,kind,entity_id,version,revision,name,payload,created_at)
		VALUES (?,?,?,?,?,?,?,?)`, id, "workflow", workflow.ID, workflow.Version, workflow.Revision, workflow.Name, payload, workflow.UpdatedAt)
}
