// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestMongoMySQLReverseIssueDispatchManifest(t *testing.T) {
	cells := map[string]any{
		"task_id": "task-1", "generation": int64(9007199254740993), "issue_id": "issue-1", "issue_sequence": int64(17),
		"project_id": "project-1", "workflow_id": "workflow-1", "state": "failed", "run_id": "run-1",
		"actor_id": int64(9), "reason": "provider rejected the dispatch", "finished_at": "2026-12-15T09:30:00.012345678Z",
		"reservation": json.RawMessage(`{"dispatchKey":"key-1"}`),
	}
	table := reverseIssueDispatchManifestRelation.name
	if _, err := NewMySQLReverseStageRowForFormat(0, table, cells); err == nil {
		t.Fatal("the legacy manifest accepted an Issue dispatch attempt")
	}
	row, err := NewMySQLReverseStageRowForFormat(2, table, cells)
	if err != nil {
		t.Fatal(err)
	}
	cells["generation"] = int64(8)
	previous, err := NewMySQLReverseStageRowForFormat(2, table, cells)
	if err != nil {
		t.Fatal(err)
	}
	proof := MongoMySQLReverseSourceProof{Format: 2}
	binding := proof.DigestBinding("snapshot")
	digest, counts, ordered, err := BindMySQLReverseStageRowsForFormat(proof.Format, binding, []MySQLReverseStageRow{row, previous})
	if err != nil || counts[table] != 2 || len(ordered) != 2 || ordered[0].Values[1] != int64(8) {
		t.Fatalf("v2 did not bind rows in primary-key order: %v", err)
	}
	again, _, _, err := BindMySQLReverseStageRowsForFormat(proof.Format, binding, []MySQLReverseStageRow{previous, row})
	if err != nil || again != digest {
		t.Fatalf("manifest digest changed when input order changed: %v", err)
	}
	cells["finished_at"] = "2026-12-15T09:30:00.012345679Z"
	changedRow, err := NewMySQLReverseStageRowForFormat(2, table, cells)
	if err != nil {
		t.Fatal(err)
	}
	changed, _, _, err := BindMySQLReverseStageRowsForFormat(proof.Format, binding, []MySQLReverseStageRow{changedRow, row})
	if err != nil || changed == digest {
		t.Fatalf("manifest digest did not bind the exact stored completion time: %v", err)
	}
	if _, _, _, err := BindMySQLReverseStageRowsForFormat(2, binding, []MySQLReverseStageRow{row, row}); err == nil {
		t.Fatal("duplicate Issue dispatch attempt was accepted")
	}
}

func TestMongoMySQLReverseManifestFormatReconciliation(t *testing.T) {
	sha := strings.Repeat("a", 64)
	proof := MongoMySQLReverseSourceProof{
		ProjectID: "project-1", ForwardBatchID: "batch-1", OriginalMySQLIdentitySHA256: sha,
		OriginalMySQLSHA256: sha, MongoCandidateSHA256: sha, MongoReplicaSetID: strings.Repeat("1", 24),
		AuthorizationSHA256: sha, FenceSHA256: sha, SourceSHA256: sha,
	}
	legacy := MongoMySQLReverseCandidateReceipt{Kind: mongoMySQLReverseStageKind, Version: 1, Source: proof,
		DigestFormat: MongoMySQLReverseDigestFormat}
	encoded, err := json.Marshal(legacy)
	if err != nil || bytes.Contains(encoded, []byte(`"format":`)) || !validMongoMySQLStageReceiptFormat(legacy) {
		t.Fatalf("legacy stage lost its original receipt shape: %s, %v", encoded, err)
	}
	binding := proof.DigestBinding(sha)
	if !slices.Equal(binding, []string{MongoMySQLReverseDigestFormat, proof.ProjectID, proof.ForwardBatchID, sha, sha, sha, sha, sha}) {
		t.Fatalf("legacy typed manifest binding changed: %v", binding)
	}
	ledger := legacy
	ledger.Source.Format = 2
	ledger.Version = 2
	ledger.DigestFormat = MongoMySQLReverseIssueDispatchDigestFormat
	ledger.Counts = map[string]int{reverseIssueDispatchManifestRelation.name: 1}
	if !validMongoMySQLStageReceiptFormat(ledger) || !ledger.Source.matchesIntent(proof) || proof.matchesIntent(ledger.Source) {
		t.Fatal("v2 staging receipt failed exact format reconciliation")
	}
	legacy.Counts = ledger.Counts
	if validMongoMySQLStageReceiptFormat(legacy) {
		t.Fatal("v1 staging receipt accepted a v2 count")
	}
	ledger.Version = 1
	if validMongoMySQLStageReceiptFormat(ledger) {
		t.Fatal("v2 staging receipt accepted the v1 version")
	}
	native := ledger
	native.Version = MongoMySQLReverseNativeIssueFormat
	native.Source.Format = MongoMySQLReverseNativeIssueFormat
	native.DigestFormat = MongoMySQLReverseNativeIssueDigestFormat
	native.Counts = map[string]int{reverseIssueDispatchManifestRelation.name: 2, mongoMySQLReturnIssueEvidenceTable: 4}
	if validMongoMySQLStageReceiptFormat(native) {
		t.Fatal("v3 staging receipt accepted missing SQL release provenance")
	}
	native.CatalogSHA256 = mongoMySQLReturnIssueCatalogSHA256()
	if !validMongoMySQLStageReceiptFormat(native) || !native.Source.matchesIntent(proof) || native.Source.matchesIntent(ledger.Source) {
		t.Fatal("v3 staging receipt failed exact SQL release reconciliation")
	}
}

func TestMongoMySQLReverseNativeIssueEvidence(t *testing.T) {
	format := MongoMySQLReverseNativeIssueFormat
	cells := map[string]any{"kind": "run", "record_id": "record-1", "payload": []byte{0x05, 0, 0, 0, 0}}
	if _, err := NewMySQLReverseStageRowForFormat(2, mongoMySQLReturnIssueEvidenceTable, cells); err == nil {
		t.Fatal("the v2 manifest accepted a native Issue return archive record")
	}
	row, err := NewMySQLReverseStageRowForFormat(format, mongoMySQLReturnIssueEvidenceTable, cells)
	if err != nil {
		t.Fatal(err)
	}
	proof := MongoMySQLReverseSourceProof{Format: format}
	binding := proof.DigestBinding("snapshot")
	digest, counts, _, err := BindMySQLReverseStageRowsForFormat(format, binding, []MySQLReverseStageRow{row})
	if err != nil || counts[mongoMySQLReturnIssueEvidenceTable] != 1 || binding[0] != MongoMySQLReverseNativeIssueDigestFormat {
		t.Fatalf("v3 native archive row was not included in binding: %v", err)
	}
	cells["payload"] = []byte{0x05, 0, 0, 0, 0xff}
	changed, err := NewMySQLReverseStageRowForFormat(format, mongoMySQLReturnIssueEvidenceTable, cells)
	if err != nil {
		t.Fatal(err)
	}
	altered, _, _, err := BindMySQLReverseStageRowsForFormat(format, binding, []MySQLReverseStageRow{changed})
	if err != nil || altered == digest {
		t.Fatalf("v3 did not commit the exact archive bytes to the manifest: %v", err)
	}
}

func TestMongoMySQLReverseIntentRequiresMatchingAuthorizationMode(t *testing.T) {
	digest := strings.Repeat("1", 64)
	runtime := MongoMySQLReverseSourceProof{
		ProjectID: "project-1", ForwardBatchID: "batch-1", MongoReplicaSetID: strings.Repeat("a", 24),
		OriginalMySQLIdentitySHA256: digest, OriginalMySQLSHA256: digest, MongoCandidateSHA256: digest,
		AuthorizationSHA256: digest, FenceSHA256: digest, SourceSHA256: digest,
	}
	archive := runtime
	archive.Format = MongoMySQLReverseOfflineFamilyFormat
	archive.AuthorizationSHA256, archive.FenceSHA256 = "", ""
	archive.OfflineStageSHA256 = strings.Repeat("2", 64)
	native := archive
	native.Format = MongoMySQLReverseNativeFamilyFormat
	native.FamilyLineageSHA256 = strings.Repeat("3", 64)
	destination := MySQLReverseCandidate{
		ServerUUID: "aabbccdd-0000-0000-0000-111111111111", Database: "mantis_candidate",
		WriterAccount: "stage@fixture", ReaderAccount: "verify@fixture",
	}
	for _, proof := range []MongoMySQLReverseSourceProof{runtime, archive, native} {
		if err := (MongoMySQLReverseCandidateIntent{Candidate: destination, Source: proof}).Validate(); err != nil {
			t.Fatalf("valid authorization mode %d failed: %v", proof.Format, err)
		}
	}
	for _, tc := range []struct {
		name    string
		proof   MongoMySQLReverseSourceProof
		change  func(*MongoMySQLReverseSourceProof)
		message string
	}{
		{"unknown format", archive, func(p *MongoMySQLReverseSourceProof) { p.Format = 999 }, "digest format"},
		{"different project scope", runtime, func(p *MongoMySQLReverseSourceProof) { p.ProjectID += "\tother" }, "exact authorized project"},
		{"lineage on legacy offline format", archive, func(p *MongoMySQLReverseSourceProof) { p.FamilyLineageSHA256 = digest }, "native family format"},
		{"runtime grant on offline input", archive, func(p *MongoMySQLReverseSourceProof) { p.AuthorizationSHA256 = digest }, "no prior runtime authorization"},
		{"offline evidence on authorized input", runtime, func(p *MongoMySQLReverseSourceProof) { p.OfflineStageSHA256 = digest }, "cannot consume an offline family receipt"},
		{"absent native family lineage", native, func(p *MongoMySQLReverseSourceProof) { p.FamilyLineageSHA256 = "" }, "typed plan SHA-256"},
		{"wrong replica identity", native, func(p *MongoMySQLReverseSourceProof) { p.MongoReplicaSetID = strings.Repeat("0", 24) }, "exact replica-set ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proof := tc.proof
			tc.change(&proof)
			err := (MongoMySQLReverseCandidateIntent{Candidate: destination, Source: proof}).Validate()
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("validate returned %v, want an error containing %q", err, tc.message)
			}
		})
	}
}

func TestMongoMySQLReverseIssueDispatchStageGrant(t *testing.T) {
	for _, tc := range []struct {
		privileges, object string
		staging            bool
		format             int
		allowed            bool
	}{
		{"INSERT", "`candidate`.`issue_dispatch_attempts`", true, 2, true},
		{"SELECT, INSERT", "`candidate`.`issue_dispatch_attempts`", true, 2, true},
		{"SELECT", "`candidate`.`issue_dispatch_attempts`", false, 2, true},
		{"INSERT", "`candidate`.`issue_dispatch_attempts`", true, 0, false},
		{"INSERT", "`candidate`.`issue_dispatch_attempts`", false, 2, false},
		{"UPDATE", "`candidate`.`issue_dispatch_attempts`", true, 2, false},
		{"INSERT, UPDATE", "`candidate`.`issue_dispatch_attempts`", true, 2, false},
		{"INSERT", "`source`.`issue_dispatch_attempts`", true, 2, false},
		{"INSERT", "`candidate`.*", true, 2, false},
		{"INSERT", "`candidate`.`execution_mongodb_return_issue_evidence`", true, 3, true},
		{"INSERT", "`candidate`.`execution_mongodb_return_issue_evidence`", true, 2, false},
		{"INSERT", "`candidate`.`execution_mongodb_return_issue_evidence`", false, 3, false},
		{"UPDATE", "`candidate`.`execution_mongodb_return_issue_evidence`", true, 3, false},
		{"INSERT", "`candidate`.`execution_mongodb_return_issue_schema`", true, 3, false},
		{"INSERT", "`candidate`.`repositories`", true, MongoMySQLReverseOriginalDeliveryFormat, true},
		{"INSERT", "`candidate`.`mr_delivery_states`", true, MongoMySQLReverseOriginalDeliveryFormat, true},
		{"INSERT", "`candidate`.`repositories`", true, MongoMySQLReverseNativeIssueFormat, false},
		{"INSERT, UPDATE", "`candidate`.`mr_delivery_states`", true, MongoMySQLReverseOriginalDeliveryFormat, false},
		{"INSERT", "`candidate`.`mr_delivery_states`", false, MongoMySQLReverseOriginalDeliveryFormat, false},
	} {
		grant := "GRANT " + tc.privileges + " ON " + tc.object + " TO `fixture`@`%`"
		if got := mongoMySQLCandidateStageGrant(grant, tc.privileges, tc.object, "candidate", tc.staging, tc.format); got != tc.allowed {
			t.Errorf("grant %q with staging %v and format %d: allowed=%v, want %v", grant, tc.staging, tc.format, got, tc.allowed)
		}
	}
}
