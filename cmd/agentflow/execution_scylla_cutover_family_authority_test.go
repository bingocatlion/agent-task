// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
	"agentflow/migrations"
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
	legacy := workflow
	legacy.ID, legacy.CreatedAt, legacy.UpdatedAt = "ordinary-legacy-flow", time.Time{}, time.Time{}
	seedMySQLFamilyWorkflowRevision(t, f, legacy)
	var noTimestamp bool
	if err := f.admin.QueryRowContext(t.Context(), `SELECT created_at IS NULL FROM definition_revisions
		WHERE kind='workflow' AND entity_id=?`, legacy.ID).Scan(&noTimestamp); err != nil || !noTimestamp {
		t.Fatalf("legacy workflow history must preserve the absent timestamp as SQL NULL: %v", err)
	}
	definitions := []domain.WorkflowDefinition{workflow, legacy}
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
			strings.Repeat("a", 64), strings.Repeat("b", 64), dependency, expected, definitions)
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
		first.WorkflowRevisions != len(definitions) || len(first.WorkflowsSHA256) != 64 {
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
	t.Run("archive stage and rollback", func(t *testing.T) {
		testScyllaFamilyMySQLArchiveStage(t, f, expected, []domain.WorkflowDefinition{workflow})
	})
}

const scyllaFamilyArchiveMySQLFixtureDSN = "MANTIS_EXECUTION_TEST_SCYLLA_FAMILY_ARCHIVE_MYSQL_DSN"

func testScyllaFamilyArchiveMySQLAuthority(t *testing.T, binary, dsn, originalUUID, path string,
	archiveReceipt scyllaCutoverFamilyArchiveReceipt, dependencySHA string,
) (reverseCandidateFixture, string, string) {
	t.Helper()
	var dependencies executionstorage.ScyllaMySQLFamilyDependencies
	var workflows []domain.WorkflowDefinition
	var mixed scylladb.MySQLScyllaCutoverExecutionProjection
	if err := visitApprovedScyllaFamilyArchive(path, archiveReceipt.PlanSHA256, archiveReceipt.ArchiveSHA256,
		func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			if archive.Dependencies != nil {
				dependencies = *archive.Dependencies
			}
			var err error
			workflows, err = archive.MySQLFamilyWorkflowRevisions(archiveReceipt.PlanSHA256)
			if err == nil && archive.OrdinaryDependencies != nil {
				mixed, err = archive.ProjectMySQLExecutionRows(archiveReceipt.PlanSHA256, archiveReceipt.ArchiveSHA256)
			}
			return err
		}); err != nil || len(dependencies.Accounts) == 0 || len(dependencies.Projects) == 0 {
		t.Fatalf("family archive must retain source-authorized SQL dependencies: %v", err)
	}
	f := prepareScyllaReverseCandidateBootstrap(t, dsn, originalUUID)
	f.exec(t, "GRANT SHOW DATABASES ON *.* TO 'reverse_e2e_reader'@'%'")
	f.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	seeds, workflowSeeds := dependencies, workflows
	if mixed.Receipt.Kind != "" {
		seeds, workflowSeeds = mixed.Dependencies, mixed.Workflows
	}
	for _, account := range seeds.Accounts {
		if account.State != "active" {
			t.Fatal("disposable family should only reference active source accounts")
		}
		mysqlExecFixture(t, f.admin, `INSERT INTO users (id,login_name,platform_role,created_at,updated_at)
			VALUES (?,?,?,UTC_TIMESTAMP(),UTC_TIMESTAMP())`, account.ID, account.CanonicalName, account.PlatformRole)
	}
	for _, project := range seeds.Projects {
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
	for _, workflow := range workflowSeeds {
		seedMySQLFamilyWorkflowRevision(t, f, workflow)
	}
	run := func(action string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		cmd := exec.CommandContext(t.Context(), binary, "-db-driver=scylladb", "-db-action="+action,
			"-db-reverse-candidate-server-uuid="+f.binding.ServerUUID, "-db-reverse-candidate-database="+f.binding.Database,
			"-db-reverse-candidate-writer-account="+f.binding.WriterAccount, "-db-reverse-candidate-reader-account="+f.binding.ReaderAccount)
		cmd.Dir = filepath.Dir(path)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), reverseMySQLReaderEnv + "=" + f.readerDSN,
			scyllaCutoverFamilyArchivePath + "=" + path, scyllaCutoverFamilyPlanDigest + "=" + archiveReceipt.PlanSHA256,
			scyllaCutoverFamilyArchiveDigest + "=" + archiveReceipt.ArchiveSHA256}
		return cmd.CombinedOutput()
	}
	raw, err := run(verifyScyllaCutoverFamilyMySQLACL)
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
	if changed, err := run(verifyScyllaCutoverFamilyMySQLACL); err == nil || !bytes.Contains(changed, []byte("account identity or platform role differs")) || json.Valid(changed) {
		t.Fatal("archive-bound command did not refuse changed MySQL authority without producing a receipt")
	}
	mysqlExecFixture(t, f.admin, "UPDATE users SET platform_role=? WHERE id=?", first.PlatformRole, first.ID)
	if replay, err := run(verifyScyllaCutoverFamilyMySQLACL); err != nil || !bytes.Equal(replay, raw) {
		t.Fatal("independent MySQL replay did not preserve the original archive authority receipt")
	}
	var mixedAuthoritySHA string
	if mixed.Receipt.Kind != "" {
		mixedRaw, err := run(verifyScyllaCutoverExecutionMySQLACL)
		var combined scyllaCutoverExecutionMySQLAuthorityReceipt
		expected, marshalErr := json.Marshal(mixed.Receipt)
		if err != nil || marshalErr != nil || json.Unmarshal(mixedRaw, &combined) != nil ||
			combined.Kind != "scylladb-mysql-cutover-execution-authority" || combined.ProjectionSHA256 != scyllaReverseReceiptDigest(append(expected, '\n')) ||
			combined.Authority.PlanSHA256 != receipt.PlanSHA256 || combined.Authority.ArchiveSHA256 != receipt.ArchiveSHA256 ||
			combined.Authority.DependencySHA256 != mixed.Receipt.DependencySHA256 || combined.Authority.WorkflowsSHA256 != mixed.Receipt.WorkflowsSHA256 ||
			combined.Authority.Accounts != len(seeds.Accounts) || combined.Authority.Projects != len(seeds.Projects) ||
			combined.Authority.WorkflowRevisions != len(workflowSeeds) || combined.Authority.CandidateIdentitySHA256 != receipt.CandidateIdentitySHA256 {
			t.Fatalf("combined MySQL authority did not match the approved ScyllaDB execution scope: %v", err)
		}
		authority, err := json.Marshal(combined.Authority)
		if err != nil || combined.AuthoritySHA256 != scyllaReverseReceiptDigest(append(authority, '\n')) ||
			combined.AuthoritySHA256 == scyllaReverseReceiptDigest(raw) {
			t.Fatal("combined MySQL authority did not publish the distinct target stage pin")
		}
		mixedAuthoritySHA = combined.AuthoritySHA256
		ordinaryOnly := slices.IndexFunc(workflowSeeds, func(definition domain.WorkflowDefinition) bool {
			return !slices.ContainsFunc(workflows, func(family domain.WorkflowDefinition) bool {
				return family.ID == definition.ID && family.Version == definition.Version && family.Revision == definition.Revision
			})
		})
		if ordinaryOnly < 0 {
			t.Fatal("combined authority fixture did not retain an independent ordinary workflow")
		}
		deleted := workflowSeeds[ordinaryOnly]
		mysqlExecFixture(t, f.admin, `DELETE FROM definition_revisions WHERE kind='workflow' AND entity_id=? AND version=? AND revision=?`,
			deleted.ID, deleted.Version, deleted.Revision)
		if altered, err := run(verifyScyllaCutoverExecutionMySQLACL); err == nil || !bytes.Contains(altered, []byte("no exact head or history")) || json.Valid(altered) {
			t.Fatal("combined MySQL authority accepted a missing ordinary workflow revision")
		}
		if unchanged, err := run(verifyScyllaCutoverFamilyMySQLACL); err != nil || !bytes.Equal(unchanged, raw) {
			t.Fatal("ordinary workflow drift changed the family-only authority")
		}
		seedMySQLFamilyWorkflowRevision(t, f, deleted)
		if again, err := run(verifyScyllaCutoverExecutionMySQLACL); err != nil || !bytes.Equal(again, mixedRaw) {
			t.Fatal("independent MySQL replay changed the combined authority receipt")
		}
		t.Log("RECOMMISSION_CUTOVER_EXECUTION_MYSQL_AUTHORITY verified combined project, account and workflow data on isolated MySQL")
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_AUTHORITY verified the exact ScyllaDB archive through an independent MySQL verifier")
	return f, scyllaReverseReceiptDigest(raw), mixedAuthoritySHA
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
	// Legacy catalog snapshots can omit both workflow dates. Keep the JSON
	// exact, and pass NULL to the nullable SQL column for the missing date.
	var createdAt any
	if !workflow.UpdatedAt.IsZero() {
		createdAt = workflow.UpdatedAt
	}
	mysqlExecFixture(t, f.admin, `INSERT INTO definition_revisions (id,kind,entity_id,version,revision,name,payload,created_at)
		VALUES (?,?,?,?,?,?,?,?)`, id, "workflow", workflow.ID, workflow.Version, workflow.Revision, workflow.Name, payload, createdAt)
}

func prepareScyllaFamilyMySQLStageFixture(t *testing.T, target reverseCandidateFixture) string {
	t.Helper()
	const writer = "'reverse_e2e_writer'@'%'"
	database := quoteReverseCandidateFixtureName(target.binding.Database)
	table := database + "." + executionstorage.ScyllaMySQLFamilyReturnStageTable
	// The reused reverse fixture starts with INSERT access to the legacy
	// runtime relations. This writer is authorized for the archive only.
	for _, relation := range reverseCandidateFixtureRelations {
		target.exec(t, "REVOKE INSERT ON "+database+"."+quoteReverseCandidateFixtureName(relation)+" FROM "+writer)
	}
	target.exec(t, migrations.ExecutionMySQLScyllaFamilyReturnStageRelease)
	target.exec(t, "GRANT SHOW DATABASES ON *.* TO "+writer)
	target.exec(t, "GRANT INSERT ON "+table+" TO "+writer)
	return table
}
func testScyllaFamilyMySQLArchiveStage(t *testing.T, f reverseCandidateFixture, dependencies executionstorage.ScyllaMySQLFamilyDependencies, workflows []domain.WorkflowDefinition) {
	t.Helper()
	const reader = "'reverse_e2e_reader'@'%'"
	const writer = "'reverse_e2e_writer'@'%'"
	table := prepareScyllaFamilyMySQLStageFixture(t, f)
	// Include several SQL chunks and byte values that must not be converted by
	// the connection character set. The Scylla source callback is injected to
	// force a late failure, while all destination transactions use real MySQL.
	body := bytes.Repeat([]byte{'x', 0, 0xff}, 100000)
	digest, err := dependencies.Digest()
	if err != nil {
		t.Fatal(err)
	}
	intent := executionstorage.ScyllaMySQLFamilyReturnStageIntent{Candidate: f.binding, FenceSHA256: strings.Repeat("c", 64),
		PlanSHA256: strings.Repeat("a", 64), ArchiveSHA256: scyllaReverseReceiptDigest(body), ProjectionSHA256: strings.Repeat("b", 64)}
	awaitReverseCandidateFixtureClients(t, f.admin)
	verifier := openReverseCandidateFixture(t, f.readerDSN)
	authority, err := executionstorage.VerifyScyllaMySQLFamilyAuthority(t.Context(), verifier, f.binding,
		intent.PlanSHA256, intent.ArchiveSHA256, digest, dependencies, workflows)
	verifier.Close()
	if err != nil {
		t.Fatalf("stage authority preflight: %v", err)
	}
	canonical, err := json.Marshal(authority)
	if err != nil {
		t.Fatal(err)
	}
	intent.AuthoritySHA256 = scyllaReverseReceiptDigest(append(canonical, '\n'))
	evidence := executionstorage.ScyllaMySQLFamilyReturnSourceEvidence{OriginalServerUUID: "12623345-6789-1234-5678-444444444444",
		ReturnedServerUUID: "22623345-6789-1234-5678-444444444444", Dependencies: dependencies, Workflows: workflows}
	operation := func(dsn string, input io.Reader, pin string, abort bool, want executionstorage.ScyllaMySQLFamilyReturnStageIntent, source executionstorage.ScyllaMySQLFamilyReturnSourceEvidence,
		recheckErr error,
	) (executionstorage.ScyllaMySQLFamilyReturnStageReceipt, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, f.admin)
		destination := openReverseCandidateFixture(t, dsn)
		defer destination.Close()
		return executionstorage.ProcessScyllaMySQLFamilyReturnStage(t.Context(), destination, want, input, pin, abort,
			func(_ context.Context, use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
				return use(source, func(context.Context) error { return recheckErr })
			})
	}
	count := func(want int) {
		t.Helper()
		var got int
		if err := f.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&got); err != nil || got != want {
			t.Fatalf("expected %d immutable stage rows, got %d: %v", want, got, err)
		}
	}
	f.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	badSource := evidence
	badSource.ReturnedServerUUID = f.binding.ServerUUID
	if _, err := operation(f.writerDSN, bytes.NewReader(body), "", false, intent, badSource, nil); err == nil {
		t.Fatal("stage accepted a predecessor MySQL instance as its isolated destination")
	}
	if _, err := operation(f.writerDSN, bytes.NewReader([]byte("another file")), "", false, intent, evidence, nil); err == nil {
		t.Fatal("stage accepted a different archive body")
	}
	closing := errors.New("fixture stops source authorization before commit")
	if _, err := operation(f.writerDSN, bytes.NewReader(body), "", false, intent, evidence, closing); !errors.Is(err, closing) {
		t.Fatalf("late source failure did not stop archive commit: %v", err)
	}
	count(0)
	staged, err := operation(f.writerDSN, bytes.NewReader(body), "", false, intent, evidence, nil)
	if err != nil || staged.ArchiveBytes != len(body) || staged.ArchiveChunks < 2 || !staged.AbortedAt.IsZero() {
		t.Fatalf("real MySQL did not stage the complete byte stream: %v", err)
	}
	count(staged.ArchiveChunks + 1)
	if replay, err := operation(f.writerDSN, bytes.NewReader(body), "", false, intent, evidence, nil); err != nil || replay != staged {
		t.Fatalf("stage writer replay changed its receipt: %v", err)
	}
	stageBody, err := json.Marshal(staged)
	if err != nil {
		t.Fatal(err)
	}
	pin := scyllaReverseReceiptDigest(append(stageBody, '\n'))
	f.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := operation(f.readerDSN, nil, pin, false, intent, evidence, nil); err != nil || verified != staged {
		t.Fatalf("independent MySQL reader did not reproduce the stage receipt: %v", err)
	}
	f.exec(t, "UPDATE "+table+" SET payload=CONCAT(payload,0x01) WHERE `position`=2")
	if _, err := operation(f.readerDSN, nil, pin, false, intent, evidence, nil); err == nil {
		t.Fatal("independent MySQL reader accepted a changed archive chunk")
	}
	f.exec(t, "UPDATE "+table+" SET payload=LEFT(payload,LENGTH(payload)-1) WHERE `position`=2")
	awaitReverseCandidateFixtureClients(t, f.admin)
	verify := openReverseCandidateFixture(t, f.readerDSN)
	err = executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), verify, nil)
	verify.Close()
	if err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("ordinary MySQL startup accepted the offline family stage: %v", err)
	}
	testScyllaFamilyMySQLMaterialization(t, f, table, intent, pin, evidence)
	if os.Getenv(scyllaFamilyRuntimeAuthorityFixtureEnv) == "1" {
		return
	}
	f.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	if _, err := operation(f.writerDSN, nil, pin, true, intent, evidence, closing); !errors.Is(err, closing) {
		t.Fatalf("late source failure did not roll back the abort receipt: %v", err)
	}
	count(staged.ArchiveChunks + 1)
	aborted, err := operation(f.writerDSN, nil, pin, true, intent, evidence, nil)
	if err != nil || aborted.AbortedAt.IsZero() || aborted.ArchiveSHA256 != staged.ArchiveSHA256 {
		t.Fatalf("abort did not preserve the audited archive: %v", err)
	}
	if again, err := operation(f.writerDSN, nil, pin, true, intent, evidence, nil); err != nil || again != aborted {
		t.Fatalf("abort replay changed its receipt: %v", err)
	}
	if _, err := operation(f.writerDSN, bytes.NewReader(body), "", false, intent, evidence, nil); err == nil {
		t.Fatal("an aborted offline candidate accepted another stage")
	}
	count(staged.ArchiveChunks + 2)
	f.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	f.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := operation(f.readerDSN, nil, pin, false, intent, evidence, nil); err != nil || verified != aborted {
		t.Fatalf("independent reader did not reproduce the completed abort: %v", err)
	}
	t.Log("SCYLLA_FAMILY_MYSQL_STAGE verified atomic private archive, independent readback, rollback and durable abort")
}

func testScyllaCutoverFamilyStageCommands(t *testing.T, target reverseCandidateFixture, command func(string, string, string) *exec.Cmd,
	fenceSHA, archiveSHA string, projection scylladb.MySQLScyllaCutoverFamilyProjectionReceipt, predecessorDSN, historicalRunID string,
	startRuntime func(stageSHA, appliedSHA, historySHA string),
) {
	t.Helper()
	const reader = "'reverse_e2e_reader'@'%'"
	const writer = "'reverse_e2e_writer'@'%'"
	stage := prepareScyllaFamilyMySQLStageFixture(t, target)
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	run := func(action, pin string) []byte {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		raw, err := command(action, pin, "").CombinedOutput()
		if err != nil {
			// Report fixed categories only. The raw process output is private.
			for _, reason := range []string{
				"family archive stage inputs", "family archive stage destination isolation",
				"family archive stage target account", "family archive stage target authority",
				"family archive stage write", "family archive stage readback",
				"family archive stage final target account", "family archive stage final source evidence",
				"could not connect to MySQL", "requires dedicated MySQL credentials",
				"requires separate offline writer credentials", "requires a dedicated offline ScyllaDB configuration",
				"ScyllaDB family return source fence differs", "context deadline exceeded",
				"MySQL reverse candidate database operation failed", "MySQL reverse relation", "MySQL reverse column",
				"flag provided but not defined", "unsupported database action", "reverse candidate flags require",
			} {
				if bytes.Contains(raw, []byte(reason)) {
					t.Fatalf("archive command %s failed: %s", action, reason)
				}
			}
			t.Fatalf("archive command %s failed: %T", action, err)
		}
		return raw
	}
	staged := run(stageScyllaCutoverFamilyMySQL, "")
	var receipt executionstorage.ScyllaMySQLFamilyReturnStageReceipt
	if err := json.Unmarshal(staged, &receipt); err != nil || receipt.FenceSHA256 != fenceSHA ||
		receipt.ArchiveSHA256 != archiveSHA || receipt.ArchiveChunks <= 0 || !receipt.AbortedAt.IsZero() {
		t.Fatal("SQL stage receipt did not bind the exact sealed ScyllaDB archive")
	}
	pin := scyllaReverseReceiptDigest(staged)
	target.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if checked := run(verifyScyllaCutoverFamilyMySQLStage, pin); !bytes.Equal(checked, staged) {
		t.Fatal("independent SQL stage reader changed the verified archive receipt")
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_ARCHIVE_STORED verified archive stage commit and independent readback")
	testScyllaCutoverFamilyMaterializationCommands(t, target, command, stage, pin, projection, predecessorDSN, historicalRunID, startRuntime)
	if startRuntime != nil {
		return
	}
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	aborted := run(abortScyllaCutoverFamilyMySQLStage, pin)
	var stopped executionstorage.ScyllaMySQLFamilyReturnStageReceipt
	if err := json.Unmarshal(aborted, &stopped); err != nil || stopped.AbortedAt.IsZero() {
		t.Fatal("SQL stage abort did not produce a durable audit receipt")
	}
	stopped.AbortedAt = time.Time{}
	if stopped != receipt {
		t.Fatal("SQL stage abort altered the original staged receipt")
	}
	target.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if checked := run(verifyScyllaCutoverFamilyMySQLStage, pin); !bytes.Equal(checked, aborted) {
		t.Fatal("independent SQL stage reader did not reproduce the abort decision")
	}
	t.Log("RECOMMISSION_CUTOVER_FAMILY_MYSQL_STAGE verified private ScyllaDB archive import, independent MySQL audit and abort")
}
