// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoFrozenInsightHandoffFlags(t *testing.T) {
	file := "-" + mongoHandoffInsightFileFlag + "=coverage.json"
	digest := "-" + mongoHandoffInsightSHAFlag + "=" + strings.Repeat("a", 64)
	authorize := string(executionmongo.AuthorizeMySQLMongoHandoff)
	abort := string(executionmongo.AbortMySQLMongoHandoff)
	for _, tc := range []struct {
		name, action string
		args         []string
		ok           bool
	}{
		{"default authorize", authorize, nil, true},
		{"approved authorize", authorize, []string{file, digest}, true},
		{"missing file", authorize, []string{digest}, false},
		{"missing digest", authorize, []string{file}, false},
		{"independent verification", migrationMongoHandoffVerify, []string{digest}, true},
		{"verify cannot use file", migrationMongoHandoffVerify, []string{file, digest}, false},
		{"abort cannot accept an approval", abort, []string{digest, file}, false},
		{"offline verification cannot accept a handoff approval", migrationMongoVerifyAction, []string{digest}, false},
		{"stage cannot accept a handoff approval", migrationMongoStageAction, []string{file, digest}, false},
		{"runtime cannot accept a handoff approval", "", []string{file, digest}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet(tc.name, flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			registerMySQLMongoMigrationFlags(fs)
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			if err := validateMySQLMongoCommandFlags(fs, tc.action); (err == nil) != tc.ok {
				t.Fatalf("handoff approval flag check = %v, allowed %t", err, tc.ok)
			}
		})
	}
}

const fixtureOriginalInsightSource = "handoff-insight-original"
const fixtureUnusedInsightSource = "handoff-insight-unused"

func seedMySQLMongoHandoffInsight(t *testing.T, source *sql.DB) {
	t.Helper()
	at := time.Date(2026, 10, 12, 11, 12, 13, 654000000, time.UTC)
	hash := func(body []byte) string { return fmt.Sprintf("%x", sha256.Sum256(body)) }
	for _, id := range []string{fixtureOriginalInsightSource, fixtureUnusedInsightSource} {
		def := domain.InsightSource{ID: id, ProjectID: myMongoFixtureProject, ExpiresAt: at.Add(time.Hour)}
		payload, err := json.Marshal(def)
		if err != nil {
			t.Fatal(err)
		}
		mysqlExecFixture(t, source, "INSERT INTO insight_sources (id,project_id,token_hash,payload,expires_at) VALUES (?,?,?,?,?)",
			def.ID, def.ProjectID, hash([]byte("disposable-handoff-fixture:"+id)), payload, def.ExpiresAt)
	}
	record := domain.InsightExecution{ID: "handoff-record", ExternalExecutionID: "handoff-execution", Type: "workflow_execution",
		Workflow: domain.InsightWorkflow{ID: "fixture", Name: "Fixture"}, StartedAt: at.Add(-time.Minute),
		FinishedAt: at, Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", InputTokens: 19, CostStatus: "unknown"}}}
	payload, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, source, `INSERT INTO insight_executions
		(id,execution_key,source_id,project_id,user_id,payload,content_hash,finished_at,received_at) VALUES (?,?,?,?,?,?,?,?,?)`,
		hash([]byte(fixtureOriginalInsightSource+"\x00"+record.ID)), hash([]byte(fixtureOriginalInsightSource+"\x00"+record.ExternalExecutionID)),
		fixtureOriginalInsightSource, myMongoFixtureProject, 0, payload, hash(payload), at, at.Add(time.Second))
}

func TestMySQLMongoApprovedFrozenInsightHandoff(t *testing.T) {
	const env = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_APPROVED_INSIGHT_HANDOFF"
	if mode := os.Getenv(env); mode == "" {
		t.Skip("requires a clean authenticated MySQL/MongoDB handoff fixture")
	} else if mode != "1" {
		t.Fatalf("set %s=1 for a fresh dedicated fixture", env)
	}
	f := prepareMySQLMongoHandoffFixture(t, "insight-coverage")
	const authorize = string(executionmongo.AuthorizeMySQLMongoHandoff)
	coverageRaw, err := f.client.run(t.Context(), migrationMongoVerifyAction, f.intent.Stage, f.client.source, "-"+mongoFrozenInsightCoverageFlag)
	var approved executionmongo.MySQLMongoFrozenInsightVerification
	if err != nil || json.Unmarshal(coverageRaw, &approved) != nil || approved.TargetWriteAuthorized ||
		approved.Coverage.SourceCount != 2 || approved.Coverage.ExecutionCount != 1 {
		t.Fatalf("independent coverage did not include the used and unused original identities: %+v, %v", approved, err)
	}

	writeApproval := func(body []byte) (string, string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "approved-coverage.json")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return "-" + mongoHandoffInsightFileFlag + "=" + path, fmt.Sprintf("%x", sha256.Sum256(body))
	}
	file, sha := writeApproval(coverageRaw)
	intent := f.intent
	intent.FrozenInsightSHA256 = sha
	reject := func(fixture mysqlMongoHandoffFixture, approval executionmongo.MySQLMongoHandoffIntent, reference, reason string) {
		t.Helper()
		receipt, body, err := fixture.decision(t, authorize, f.client.source, approval, reference)
		if err == nil || !strings.Contains(err.Error(), reason) || receipt.Kind != "" || len(body) != 0 {
			t.Fatalf("expected no handoff receipt and error %q: %v", reason, err)
		}
		f.assertDecisionCount(t, 0)
	}

	reject(f, intent, file, "outside its dedicated scope")
	f.narrowStager(t)
	f.rejectDecision(t, authorize, f.client.source, "insight_executions contains data outside")
	f.assertDecisionCount(t, 0)
	readerAsWriter := f
	readerCLI := *f.client
	readerCLI.stager = f.client.reader
	readerAsWriter.client = &readerCLI
	reject(readerAsWriter, intent, file, "exact dedicated operation login")

	wrongSHA := intent
	wrongSHA.FrozenInsightSHA256 = strings.Repeat("a", 64)
	reject(f, wrongSHA, file, "differs from the approved SHA-256")
	noNewlineFile, noNewlineSHA := writeApproval(bytes.TrimSuffix(coverageRaw, []byte("\n")))
	wrongSHA.FrozenInsightSHA256 = noNewlineSHA
	reject(f, wrongSHA, noNewlineFile, "exact independent CLI receipt")

	var changed bytes.Buffer
	wrongRoster := approved
	wrongRoster.Coverage.SourceRosterSHA = strings.Repeat("b", 64)
	if err := writeExecutionMigrationReport(&changed, "fixture changed roster", wrongRoster); err != nil {
		t.Fatal(err)
	}
	changedFile, changedSHA := writeApproval(changed.Bytes())
	wrongSHA.FrozenInsightSHA256 = changedSHA
	reject(f, wrongSHA, changedFile, "independently approved source roster")

	nativeSources := f.admin.Collection("execution_insight_sources")
	for _, id := range []string{fixtureOriginalInsightSource, "unapproved-new-insight-source"} {
		if _, err := nativeSources.InsertOne(t.Context(), bson.M{"_id": id, "project_id": intent.Stage.ProjectID,
			"token_hash": fmt.Sprintf("%x", sha256.Sum256([]byte("disposable-native:"+id)))}); err != nil {
			t.Fatal("could not create the disposable unexpected target source witness")
		}
	}
	reject(f, intent, file, "requires empty native Insight sources and executions")
	if _, err := nativeSources.DeleteMany(t.Context(), bson.D{}); err != nil {
		t.Fatal("could not remove the disposable ambiguous native sources")
	}
	f.assertSourceFrozen(t)
	// Refuse an unfrozen source and a freeze that would disappear on restart.
	f.unfreezeSource(t)
	reject(f, intent, file, "migration-stage requires MySQL super_read_only and performance_schema")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL super_read_only = ON")
	reject(f, intent, file, "requires persisted MySQL super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	f.assertSourceFrozen(t)

	receipt, raw, err := f.decision(t, authorize, f.client.source, intent, file)
	if err != nil || receipt.Intent != intent || !receipt.RuntimeWriterAuthorized || receipt.State != "authorized" {
		t.Fatalf("approved coverage handoff = %+v, %v", receipt, err)
	}
	for _, sensitive := range []string{fixtureOriginalInsightSource, fixtureUnusedInsightSource,
		fmt.Sprintf("%x", sha256.Sum256([]byte("disposable-handoff-fixture:"+fixtureOriginalInsightSource)))} {
		if bytes.Contains(coverageRaw, []byte(sensitive)) || bytes.Contains(raw, []byte(sensitive)) {
			t.Fatal("coverage or handoff receipt exposed an original Insight identity or credential digest")
		}
	}
	f.assertDecisionCount(t, 1)
	f.rejectDecision(t, migrationMongoHandoffVerify, "", "different handoff intent")
	f.intent = intent
	f.assertExactDecision(t, migrationMongoHandoffVerify, raw)
	f.assertNoNativeInsightRows(t)
	f.assertSourceFrozen(t)
	if body, err := f.client.run(t.Context(), migrationMongoVerifyAction, intent.Stage, f.client.source, "-"+mongoFrozenInsightCoverageFlag); err == nil || !strings.Contains(err.Error(), "before any handoff decision") || len(body) != 0 {
		t.Fatalf("pre-handoff coverage reader accepted the authorized candidate: %v", err)
	}
	f.rejectWorker(t, "", f.client.reader, intent.Candidate.IdentitySHA256, fmt.Sprintf("%x", sha256.Sum256(raw)),
		"api", "requires -role worker")
	t.Log("mongo_forward_approved_insight_handoff=verified")
}

func (f mysqlMongoHandoffFixture) assertNoNativeInsightRows(t *testing.T) {
	t.Helper()
	for _, collection := range []string{"execution_insight_sources", "execution_insight_executions"} {
		if count, err := f.admin.Collection(collection).CountDocuments(t.Context(), bson.D{}); err != nil || count != 0 {
			t.Fatalf("authorization created native Insight data in %s: %d, %v", collection, count, err)
		}
	}
}

// assertLegacyMySQLMongoHandoffWire pins the receipt layout that existed
// before opt-in Insight approval. Do not marshal the current receipt type
// when checking the compatibility of its optional fields.
func assertLegacyMySQLMongoHandoffWire(t *testing.T, intent executionmongo.MySQLMongoHandoffIntent,
	decidedAt time.Time, raw []byte,
) {
	t.Helper()
	type legacyIntent struct {
		Stage               executionmongo.MySQLMongoProjectMigration `json:"stage"`
		Candidate           executionmongo.MySQLMongoCandidate        `json:"candidate"`
		VerifiedStageSHA256 string                                    `json:"verifiedStageSha256"`
		RuntimeAccount      executionmongo.MongoMigrationAccount      `json:"runtimeAccount"`
	}
	want := struct {
		Kind                    string       `json:"kind"`
		Version                 int          `json:"version"`
		Scope                   string       `json:"scope"`
		State                   string       `json:"state"`
		Intent                  legacyIntent `json:"intent"`
		DecidedAt               time.Time    `json:"decidedAt"`
		RuntimeWriterAuthorized bool         `json:"runtimeWriterAuthorized"`
	}{
		Kind: "mysql-mongodb-project-handoff", Version: 1, Scope: "isolated-settled-project-worker", State: "authorized",
		Intent:    legacyIntent{intent.Stage, intent.Candidate, intent.VerifiedStageSHA256, intent.RuntimeAccount},
		DecidedAt: decidedAt, RuntimeWriterAuthorized: true,
	}
	encoded, err := json.Marshal(want)
	if err != nil || !bytes.Equal(raw, append(encoded, '\n')) {
		t.Fatal("ordinary authorize output differs from the original exact v1 receipt layout")
	}
}
