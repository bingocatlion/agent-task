// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"testing"
)

func TestScyllaRecommissionStartupDecisionBindsExactBytesAndAuditor(t *testing.T) {
	const auditor = "fixture_auditor"
	decision := MySQLScyllaWorkerRecommissionDecision{
		Kind: "scylladb-mysql-worker-recommission-authorized", Version: 1, RuntimeWriterAuthorized: true,
		Catalog: MySQLScyllaWorkerRecommissionCatalogReceipt{Version: scyllaProjectRecommissionCatalogVersion},
	}
	decision.Plan.Restore.Binding.ScyllaAuditor = auditor
	encode := func(value MySQLScyllaWorkerRecommissionDecision) []byte {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	raw := encode(decision)
	digest := artifactDigest(append(append([]byte{}, raw...), '\n'))
	if actual, err := decodeScyllaRecommissionStartupDecision(raw, auditor, digest); err != nil || actual != decision {
		t.Fatalf("exact stored authorization failed: %v", err)
	}
	test := func(name string, raw []byte, actor, sha string) {
		t.Run(name, func(t *testing.T) {
			if value, err := decodeScyllaRecommissionStartupDecision(raw, actor, sha); err == nil || value != (MySQLScyllaWorkerRecommissionDecision{}) {
				t.Fatal("invalid authorization exposed a Worker decision")
			}
		})
	}
	test("digest without newline", raw, auditor, artifactDigest(raw))
	test("different auditor", raw, "foreign_auditor", digest)
	test("uncanonical JSON with matching digest", append(raw, '\n'), auditor, artifactDigest(append(append([]byte{}, raw...), '\n', '\n')))
	decision.RuntimeWriterAuthorized = false
	denied := encode(decision)
	test("record denies writes", denied, auditor, artifactDigest(append(append([]byte{}, denied...), '\n')))
	decision.RuntimeWriterAuthorized = true
	decision.Catalog.Version = 27
	legacy := encode(decision)
	test("legacy schema", legacy, auditor, artifactDigest(append(append([]byte{}, legacy...), '\n')))
}
