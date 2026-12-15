// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestCutoverRuntimeDecisionBindsCanonicalReceiptAndPhysicalInstallation(t *testing.T) {
	steps, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	release := steps[len(steps)-1].Migration
	plan := MySQLScyllaCutoverPlan{Kind: "scylladb-mysql-cutover-plan", Version: 1, APIRole: "api_writer", WorkerRole: "worker_writer",
		VerifiedDecisionSHA256: strings.Repeat("a", 64), NativeSnapshotSHA256: strings.Repeat("b", 64), CutoverRelease: release,
		Tables: []MySQLScyllaCutoverTable{{Name: mySQLHandoffTable, ID: gocql.UUID{7}}}}
	planSHA, err := hashMySQLScyllaReport(plan)
	if err != nil {
		t.Fatal(err)
	}
	catalog := scyllaProjectCutoverCatalog{release: release, tableID: gocql.UUID{29},
		record: catalogRecord{state: catalogApplied, version: 29, batch: planSHA}}
	installed := catalog.cutoverInstallReceipt(planSHA)
	installSHA, err := hashMySQLScyllaReport(installed)
	if err != nil {
		t.Fatal(err)
	}
	decision := MySQLScyllaCutoverDecision{Kind: "scylladb-mysql-runtime-cutover-authorized", Version: 1, RuntimeWriterAuthorized: true,
		DecisionRole: "signer", Plan: plan, Installed: installed, VerifiedInstallSHA256: installSHA}
	raw, err := json.Marshal(decision)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := hashMySQLScyllaReport(decision)
	if err != nil {
		t.Fatal(err)
	}
	for service, role := range map[string]string{"api": "api_writer", "worker": "worker_writer"} {
		if _, err := decodeCutoverRuntimeDecision(raw, digest, role, service, catalog); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(body []byte, hash, service string, current scyllaProjectCutoverCatalog) {
		t.Helper()
		if _, err := decodeCutoverRuntimeDecision(body, hash, "api_writer", service, current); err == nil {
			t.Fatal("accepted an unauthorized service, receipt or journal")
		}
	}
	reject(raw, artifactDigest(raw), "api", catalog)
	reject(append([]byte(" "), raw...), digest, "api", catalog)
	reject(raw, digest, "worker", catalog)
	reject(raw, digest, "all", catalog)
	changed := catalog
	changed.tableID[1]++
	reject(raw, digest, "api", changed)
	changed = catalog
	changed.record.state = catalogPrepared
	reject(raw, digest, "api", changed)
	decision.Plan.Tables[0].ID[0]++
	rewritten, err := json.Marshal(decision)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := hashMySQLScyllaReport(decision)
	if err != nil {
		t.Fatal(err)
	}
	reject(rewritten, hash, "api", catalog)
}

func TestCutoverRuntimeAuditOnlyInsideVerifiedCallback(t *testing.T) {
	session := &gocql.Session{}
	audit := executionstorage.Audit{Version: 29, TargetVersion: 29, History: []executionstorage.Migration{{Version: 1}}}
	ctx := context.Background()
	const keyspace = "authorized"
	if _, ok := cutoverRuntimeAudit(ctx, session, keyspace); ok {
		t.Fatal("ordinary startup received cutover authority")
	}
	var retained context.Context
	failure := errors.New("heartbeat failed")
	cleaned := false
	rollback, err := withCutoverRuntimeAudit(ctx, session, keyspace, audit, func(scoped context.Context, runtime *gocql.Session) (func(), error) {
		retained = context.WithoutCancel(scoped)
		got, err := AuditCatalog(scoped, runtime, keyspace)
		if err != nil || got.Version != 29 {
			t.Fatal("missing scoped v29 audit")
		}
		got.History[0].Version++
		if audit.History[0].Version != 1 {
			t.Fatal("repository changed the shared audit")
		}
		if _, ok := cutoverRuntimeAudit(scoped, &gocql.Session{}, keyspace); ok {
			t.Fatal("accepted another session")
		}
		if _, ok := cutoverRuntimeAudit(scoped, session, "another"); ok {
			t.Fatal("accepted another keyspace")
		}
		return func() { cleaned = true }, failure
	})
	if !errors.Is(err, failure) || rollback == nil {
		t.Fatal("lost failed heartbeat cleanup")
	}
	rollback()
	if !cleaned {
		t.Fatal("failed heartbeat was not removed")
	}
	if _, ok := cutoverRuntimeAudit(retained, session, keyspace); ok {
		t.Fatal("cutover authority outlived callback")
	}
}
