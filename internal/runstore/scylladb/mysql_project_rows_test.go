// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestMySQLTimelineProofBindsTheV2Run(t *testing.T) {
	v1 := executionstorage.MySQLMongoProjectExportVersion
	v2 := executionstorage.MySQLMongoIssueDispatchExportVersion
	for _, tt := range []struct {
		name    string
		version int
		id      string
		tuple   string
		valid   bool
	}{
		{"v1 retains its tuple", v1, "run-a", `[3,"bG9n"]`, true},
		{"v2 binds the complete coordinate", v2, "5:run-arun-a", `["run-a",3,"bG9n"]`, true},
		{"v2 rejects the v1 tuple", v2, "5:run-arun-a", `[3,"bG9n"]`, false},
		{"v2 rejects a different encoded Run", v2, "5:run-arun-a", `["run-b",3,"bG9n"]`, false},
		{"v2 rejects a different row suffix", v2, "5:run-arun-b", `["run-a",3,"bG9n"]`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row := executionstorage.MySQLMongoProofRow{Kind: "log", ID: tt.id, Encoded: []byte(tt.tuple)}
			runID, position, payload, err := decodeMySQLTimelineProof(tt.version, row)
			if !tt.valid {
				if !errors.Is(err, errMySQLRunImportInvalid) {
					t.Fatalf("invalid coordinate was accepted: %v", err)
				}
				return
			}
			if err != nil || runID != "run-a" || position != 3 || string(payload) != "log" {
				t.Fatalf("unexpected timeline proof: %q, %d, %q, %v", runID, position, payload, err)
			}
		})
	}
}
