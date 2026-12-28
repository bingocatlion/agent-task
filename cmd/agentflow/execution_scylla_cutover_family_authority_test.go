// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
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
			strings.Repeat("a", 64), strings.Repeat("b", 64), dependency, expected)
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
		first.Accounts != 2 || first.DependencySHA256 != digest || len(first.CandidateIdentitySHA256) != 64 {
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
	again, err := read(f.binding, digest)
	if err != nil || again != first {
		t.Fatalf("replayed authority preflight changed the exact receipt: %v", err)
	}
	t.Log("SCYLLA_FAMILY_MYSQL_AUTHORITY verified reader-only exact replay and refusal of mismatched identity, roster, login privilege and archive history")
}
