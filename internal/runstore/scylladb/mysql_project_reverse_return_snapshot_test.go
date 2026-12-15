// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
)

func TestScyllaReturnSnapshotRequiresExactBinding(t *testing.T) {
	binding := MySQLScyllaReturnSourceBinding{Kind: mySQLReverseReturnBindingKind, Version: 1,
		Scope: mySQLReverseReturnScope, Target: executionstorage.ScyllaMySQLReturnBinding{CandidateDatabase: "return_candidate"},
		NativeSnapshotSHA256: strings.Repeat("a", 64)}
	raw, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyReverseSnapshotReturnRow(nil, raw); err == nil || !strings.Contains(err.Error(), "unexpected handoff scope") {
		t.Fatalf("legacy snapshot accepted the return scope: %v", err)
	}
	for _, required := range []bool{false, true} {
		want := &mySQLScyllaReturnExpectation{binding: binding, required: required}
		if err := verifyReverseSnapshotReturnRow(want, raw); err != nil {
			t.Fatalf("exact expected binding rejected: %v", err)
		}
		changed := [][]byte{nil, append(bytes.Clone(raw), ' '), bytes.Replace(raw, []byte("return_candidate"), []byte("other_candidate"), 1)}
		for _, altered := range changed {
			if err := verifyReverseSnapshotReturnRow(want, altered); err == nil || !strings.Contains(err.Error(), "already bound to a different") {
				t.Fatalf("return snapshot accepted malformed or mismatching binding bytes: %s, %v", altered, err)
			}
		}
	}
}

func TestScyllaNativeIssueReturnRequiresExactFormatAndFence(t *testing.T) {
	const format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	auth := strings.Repeat("a", 64)
	native := strings.Repeat("b", 64)
	const keyspace = "return_fixture"
	handoff := MySQLScyllaHandoffIntent{RuntimeRole: "forward_worker"}
	sealed := MySQLScyllaReverseSourceReceipt{
		Kind: mySQLReverseSourceKind, Version: format, Scope: mySQLReverseSourceScope, Handoff: handoff,
		AuthorizationSHA256: auth, Keyspace: keyspace, CatalogVersion: catalogMySQLIssueDispatchVersion,
		NativeSnapshotSHA256: native, SealedAt: time.Date(2026, 10, 3, 9, 8, 7, 0, time.UTC),
	}
	raw, err := json.Marshal(sealed)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := hashMySQLScyllaReport(sealed)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionstorage.ScyllaMySQLReturnIntent{Stage: executionstorage.ScyllaMySQLReverseCandidateIntent{
		Source: executionstorage.ScyllaMySQLReverseSourceProof{Format: format, AuthorizationSHA256: auth, Keyspace: keyspace, FenceSHA256: digest},
	}}
	binding, err := mySQLScyllaReturnBindingFromFence(raw, handoff, intent)
	if err != nil || !binding.matchesSnapshot(catalogMySQLIssueDispatchVersion, format) ||
		binding.NativeSnapshotSHA256 != native || binding.Target != intent.Binding() {
		t.Fatalf("the exact native Issue source fence did not bind the return: %+v %v", binding, err)
	}
	for _, otherFormat := range []int{0, executionstorage.ScyllaMySQLReverseIssueDispatchFormat} {
		altered := intent
		altered.Stage.Source.Format = otherFormat
		if _, err := mySQLScyllaReturnBindingFromFence(raw, handoff, altered); err == nil {
			t.Fatalf("format %d reused the native Issue source fence", otherFormat)
		}
	}
	altered := bytes.Replace(raw, []byte(native), []byte(strings.Repeat("c", 64)), 1)
	if _, err := mySQLScyllaReturnBindingFromFence(altered, handoff, intent); err == nil {
		t.Fatal("return binding accepted a changed source snapshot")
	}

	body, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodeMySQLScyllaReturnBinding(body); err != nil || got != binding {
		t.Fatalf("the exact native Issue binding could not be read back: %+v %v", got, err)
	}
	want := &mySQLScyllaReturnExpectation{binding: binding, sealedFence: raw, required: true}
	for _, changed := range [][]byte{
		append(bytes.Clone(body), ' '),
		bytes.Replace(body, []byte(`"version":3`), []byte(`"version":1`), 1),
		bytes.Replace(body, []byte(`"format":3`), []byte(`"format":2`), 1),
	} {
		if _, err := decodeMySQLScyllaReturnBinding(changed); err == nil || verifyReverseSnapshotReturnRow(want, changed) == nil {
			t.Fatalf("native Issue return accepted a noncanonical or cross-format binding: %s", changed)
		}
	}
	if err := verifyReverseSnapshotReturnRow(want, body); err != nil {
		t.Fatalf("exact native Issue return metadata was rejected by the snapshot: %v", err)
	}
}
