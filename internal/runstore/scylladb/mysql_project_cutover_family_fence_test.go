// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCutoverFamilyReturnFenceBindsCanonicalSourceDecision(t *testing.T) {
	digest := strings.Repeat("a", 64)
	plan := MySQLScyllaCutoverFamilyReturnPlan{Kind: "scylladb-mysql-cutover-family-return-plan", Format: cutoverFamilyReturnSnapshotFormat,
		CatalogVersion: scyllaCutoverRunFamilyVersion, VerifiedCutoverSHA256: digest, VerifiedFamilySHA256: digest,
		NativeSnapshotSHA256: digest, NativeRows: 42, RootRuns: 1, ChildRuns: 2, DependencySHA256: digest}
	planSHA, err := hashMySQLScyllaReport(plan)
	if err != nil {
		t.Fatal(err)
	}
	want := MySQLScyllaCutoverFamilyFenceReceipt{Kind: cutoverFamilyReturnFenceKind, Version: 1, Keyspace: "candidate",
		SourceIdentitySHA256: digest, VerifiedNativeReportSHA256: digest, Plan: plan, PlanSHA256: planSHA, ArchiveSHA256: digest,
		ProjectionSHA256: digest, SealedAt: time.Date(2026, 11, 29, 18, 30, 10, 12000, time.UTC)}
	marshal := func(receipt MySQLScyllaCutoverFamilyFenceReceipt) []byte {
		t.Helper()
		body, err := json.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	body := marshal(want)
	if got, err := decodeCutoverFamilyReturnFence(body); err != nil || got != want {
		t.Fatalf("permanent decision did not reproduce the sealed receipt: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*MySQLScyllaCutoverFamilyFenceReceipt)
	}{
		{"legacy version", func(f *MySQLScyllaCutoverFamilyFenceReceipt) { f.Version = 0 }},
		{"changed native rows", func(f *MySQLScyllaCutoverFamilyFenceReceipt) { f.Plan.NativeRows++ }},
		{"missing projection", func(f *MySQLScyllaCutoverFamilyFenceReceipt) { f.ProjectionSHA256 = "" }},
		{"unknown projection scope", func(f *MySQLScyllaCutoverFamilyFenceReceipt) { f.ProjectionScope = "unknown" }},
		{"combined scope without ordinary evidence", func(f *MySQLScyllaCutoverFamilyFenceReceipt) {
			f.ProjectionScope = cutoverExecutionMySQLProjectionKind
		}},
		{"bad phase clock", func(f *MySQLScyllaCutoverFamilyFenceReceipt) { f.SealedAt = f.SealedAt.Add(time.Nanosecond) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			bad := want
			test.change(&bad)
			if _, err := decodeCutoverFamilyReturnFence(marshal(bad)); !errors.Is(err, errCutoverFamilyReturnFence) {
				t.Fatalf("invalid seal accepted: %v", err)
			}
		})
	}
	if _, err := decodeCutoverFamilyReturnFence(append(bytes.Clone(body), '\n')); !errors.Is(err, errCutoverFamilyReturnFence) {
		t.Fatalf("noncanonical seal accepted: %v", err)
	}
	want.ProjectionScope = cutoverExecutionMySQLProjectionKind
	want.Plan.OrdinaryDependencySHA256 = strings.Repeat("b", 64)
	want.PlanSHA256, err = hashMySQLScyllaReport(want.Plan)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodeCutoverFamilyReturnFence(marshal(want)); err != nil || got != want {
		t.Fatalf("permanent decision lost the combined scope: %v", err)
	}
}
