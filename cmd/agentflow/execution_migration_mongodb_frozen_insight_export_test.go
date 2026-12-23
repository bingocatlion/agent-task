// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMySQLMongoFrozenInsightIdentityExportFlags(t *testing.T) {
	path := "-" + mongoFrozenInsightExportFlag + "=receipt.json"
	digest := "-" + mongoFrozenInsightExportSHAFlag + "=" + strings.Repeat("a", 64)
	replay := "-" + mongoFrozenInsightReplayEvidenceFlag
	for _, tc := range []struct {
		name   string
		action string
		args   []string
		want   string
	}{
		{name: "ordinary verify", action: migrationMongoVerifyAction},
		{name: "identity export", action: migrationMongoVerifyAction, args: []string{path, digest}},
		{name: "replay evidence export", action: migrationMongoVerifyAction, args: []string{path, digest, replay}},
		{name: "replay evidence needs approved identity export", action: migrationMongoVerifyAction, args: []string{replay}, want: "both required"},
		{name: "stage cannot export replay evidence", action: migrationMongoStageAction, args: []string{replay}, want: "cannot be used"},
		{name: "missing file", action: migrationMongoVerifyAction, args: []string{digest}, want: "both required"},
		{name: "missing approval", action: migrationMongoVerifyAction, args: []string{path}, want: "both required"},
		{name: "stage", action: migrationMongoStageAction, args: []string{path, digest}, want: "cannot be used"},
		{name: "handoff", action: migrationMongoHandoffVerify, args: []string{path, digest}, want: "cannot be used"},
		{name: "receipt mode", action: migrationMongoVerifyAction,
			args: []string{path, digest, "-" + mongoFrozenInsightCoverageFlag}, want: "cannot be used"},
		{name: "source mode", action: migrationMongoVerifyAction,
			args: []string{path, digest, "-" + mongoVerifyFrozenSourceFlag}, want: "cannot be used"},
		{name: "MR metrics mode", action: migrationMongoVerifyAction, want: "cannot be used",
			args: []string{path, digest, "-" + mongoHistoricalMRMetricsFlag + "=2026-10-01T00:00:00Z,2026-10-02T00:00:00Z,day,UTC"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet(tc.name, flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			registerMySQLMongoMigrationFlags(fs)
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			err := validateMySQLMongoCommandFlags(fs, tc.action)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("flag error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestMySQLMongoFrozenInsightIdentityExportApprovalBytes(t *testing.T) {
	want := executionmongo.MySQLMongoFrozenInsightVerification{
		Kind: "mysql-mongodb-frozen-insight-coverage", Version: 1,
	}
	var receipt bytes.Buffer
	if err := writeExecutionMigrationReport(&receipt, "test frozen Insight preflight", want); err != nil {
		t.Fatal(err)
	}
	hash := func(body []byte) string {
		digest := sha256.Sum256(body)
		return hex.EncodeToString(digest[:])
	}
	exact := receipt.Bytes()
	withoutNewline := bytes.TrimSuffix(exact, []byte("\n"))
	for _, tc := range []struct {
		name string
		body []byte
		sha  string
		want string
	}{
		{name: "exact verifier output", body: exact, sha: hash(exact)},
		{name: "hash excludes newline", body: exact, sha: hash(withoutNewline), want: "differs from the approved SHA-256"},
		{name: "reencoded file approved", body: withoutNewline, sha: hash(withoutNewline), want: "exact independent CLI receipt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "receipt.json")
			if err := os.WriteFile(path, tc.body, 0600); err != nil {
				t.Fatal(err)
			}
			got, err := readInsightReportPreflight(path, tc.sha)
			if tc.want == "" {
				if got != want || err != nil {
					t.Fatalf("preflight receipt differs: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("preflight error = %v, want %q", err, tc.want)
			}
		})
	}
}
