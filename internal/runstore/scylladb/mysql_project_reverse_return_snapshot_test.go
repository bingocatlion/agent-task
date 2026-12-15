// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestScyllaReturnSnapshotRequiresExactBinding(t *testing.T) {
	binding := MySQLScyllaReturnSourceBinding{Kind: "scylladb-mysql-reverse-return-source-binding", Version: 1,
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
