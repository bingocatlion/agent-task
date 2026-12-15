// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"slices"
	"strings"
	"testing"

	"github.com/gocql/gocql"
)

func TestScyllaCutoverRequiresTwoFreshRoles(t *testing.T) {
	target := mySQLScyllaTarget{
		candidate:    MySQLScyllaCandidate{Administrator: ConnectionConfig{Username: "admin"}, Stager: "stager", Reader: "reader"},
		handoff:      &mySQLScyllaHandoffRoles{runtime: "retired", retiredRuntime: true, returnAuditor: "audit", returnRestorer: "restore"},
		recommission: &scyllaWorkerRecommission{decisionRole: "decision", nextWorkerRole: "commissioned"},
	}
	if err := target.checkCutoverRoleNames("api", "worker"); err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"admin", "stager", "reader", "retired", "audit", "restore", "decision", "commissioned", "", "unsafe-role"} {
		if target.checkCutoverRoleNames("api", role) == nil || target.checkCutoverRoleNames(role, "worker") == nil {
			t.Fatalf("accepted cutover role %q", role)
		}
	}
	if target.checkCutoverRoleNames("shared", "shared") == nil {
		t.Fatal("accepted one identity for both writers")
	}
}

func TestScyllaCutoverBindsExactPhysicalCatalog(t *testing.T) {
	b, err := newScyllaRecommissionBaseline()
	if err != nil {
		t.Fatal(err)
	}
	b.sealed = true
	b.liveSnapshot.digest = strings.Repeat("a", 64)
	b.tableIDs = make(map[string]gocql.UUID)
	catalog := scyllaProjectRecommissionCatalog{restore: scyllaProjectRestoreCatalog{tableID: gocql.UUID{254}}, tableID: gocql.UUID{255}}
	rows := []MySQLScyllaCutoverTable{{scyllaProjectRestoreTable, catalog.restore.tableID}, {scyllaProjectRecommissionTable, catalog.tableID}}
	for i, table := range b.tables {
		b.tableIDs[table.name] = gocql.UUID{byte(i + 1)}
		rows = append(rows, MySQLScyllaCutoverTable{table.name, b.tableIDs[table.name]})
	}
	first, err := b.matchCutoverTables(catalog, slices.Clone(rows))
	if err != nil || len(first) != len(rows) || !slices.IsSortedFunc(first, func(a, b MySQLScyllaCutoverTable) int { return strings.Compare(a.Name, b.Name) }) {
		t.Fatalf("incomplete or unordered table list: %v", err)
	}
	again := slices.Clone(rows)
	slices.Reverse(again)
	second, err := b.matchCutoverTables(catalog, again)
	if err != nil || !slices.Equal(first, second) {
		t.Fatalf("physical order changed the cutover receipt: %v", err)
	}
	reject := func(candidate []MySQLScyllaCutoverTable) {
		t.Helper()
		if _, err := b.matchCutoverTables(catalog, candidate); err == nil {
			t.Fatal("accepted an unverified physical catalog")
		}
	}
	reject(rows[1:])
	reject(append(slices.Clone(rows), rows[0]))
	for i := range rows {
		changed := slices.Clone(rows)
		changed[i].ID = gocql.UUID{1, 2}
		reject(changed)
	}
	duplicate := slices.Clone(rows)
	duplicate[1] = duplicate[0]
	reject(duplicate)
	duplicate[1] = rows[1]
	duplicate[1].ID = rows[0].ID
	alias := catalog
	alias.tableID = catalog.restore.tableID
	if _, err := b.matchCutoverTables(alias, duplicate); err == nil {
		t.Fatal("accepted the same physical UUID for both journal tables")
	}
	b.liveSnapshot = reverseSourceSnapshot{}
	reject(rows)
}

func TestScyllaCutoverPlanIsReadOnlyAndReproducible(t *testing.T) {
	var decision MySQLScyllaWorkerRecommissionDecision
	decision.RuntimeWriterAuthorized = true
	decision.Catalog.Version = 28
	binding := &decision.Plan.Restore.Binding
	binding.Source.ProjectID, binding.Source.Keyspace = "project", "candidate"
	binding.Source.OriginalMySQLIdentitySHA256 = strings.Repeat("a", 64)
	binding.CandidateIdentitySHA256 = strings.Repeat("b", 64)
	binding.Source.ScyllaCandidateSHA256 = strings.Repeat("c", 64)
	pin := &MySQLScyllaRecommissionWorkload{RunID: "approved", Fingerprint: strings.Repeat("d", 64)}
	digest := strings.Repeat("e", 64)
	snapshot := reverseSourceSnapshot{digest: strings.Repeat("f", 64)}
	tables := []MySQLScyllaCutoverTable{{projectTable, gocql.UUID{1}}}
	manifest, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	release := manifest[len(manifest)-1].Migration
	plan := bindMySQLScyllaCutoverPlan(decision, digest, "api", "worker", pin, snapshot, tables, release)
	if plan.RuntimeWriterAuthorized || plan.CutoverRelease != release || plan.Catalog != decision.Catalog || plan.VerifiedDecisionSHA256 != digest ||
		plan.APIRole != "api" || plan.WorkerRole != "worker" || plan.WorkloadRunID != pin.RunID || plan.WorkloadFingerprint != pin.Fingerprint ||
		plan.OriginalMySQLIdentitySHA256 != binding.Source.OriginalMySQLIdentitySHA256 || plan.ReturnedMySQLIdentitySHA256 != binding.CandidateIdentitySHA256 ||
		plan.ScyllaCandidateSHA256 != binding.Source.ScyllaCandidateSHA256 || plan.NativeSnapshotSHA256 != snapshot.digest || !slices.Equal(plan.Tables, tables) {
		t.Fatal("cutover plan lost its read-only scope or verified identity")
	}
	hash := func(p MySQLScyllaCutoverPlan) string {
		t.Helper()
		value, err := hashMySQLScyllaReport(p)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	want := hash(plan)
	changed := plan
	changed.CutoverRelease.SHA256 = strings.Repeat("0", 64)
	if hash(changed) == want {
		t.Fatal("future release is missing from the approved plan digest")
	}
	if hash(bindMySQLScyllaCutoverPlan(decision, digest, "api", "worker", pin, snapshot, tables, release)) != want {
		t.Fatal("same evidence produced a different receipt")
	}
	pin.RunID = "changed"
	if hash(plan) != want || hash(bindMySQLScyllaCutoverPlan(decision, digest, "api", "worker", nil, snapshot, tables, release)) == want {
		t.Fatal("cutover plan did not pin a private copy of the approved workload")
	}
}
