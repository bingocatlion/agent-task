// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestMySQLExecutionCatalogSuppliesFirstWriteGrantProfile(t *testing.T) {
	digest := strings.Repeat("a", 64)
	intent := executionstorage.ScyllaMySQLOrdinaryReturnIntent{
		ProspectiveAPI: "api@%", VerifiedBaselineSHA256: digest,
		Baseline: executionstorage.ScyllaMySQLActivationBaselineIntent{
			ProspectiveRuntime: "worker@%", VerifiedRecoverySHA256: digest,
			Return: executionstorage.ScyllaMySQLReturnIntent{
				Stage: executionstorage.ScyllaMySQLReverseCandidateIntent{
					Candidate: executionstorage.MySQLReverseCandidate{ServerUUID: "11111111-2222-4333-8444-555555555555",
						Database: "execution_candidate", WriterAccount: "staging@%", ReaderAccount: "reader@%"},
					Source: executionstorage.ScyllaMySQLReverseSourceProof{
						ProjectID: "project", ForwardBatchID: "batch", Keyspace: "candidate",
						SourceSHA256: digest, OriginalMySQLIdentitySHA256: digest, OriginalMySQLSHA256: digest, ScyllaCandidateSHA256: digest,
						AuthorizationSHA256: digest, FenceSHA256: digest, NativeEvidenceSHA256: digest,
					},
				},
				VerifiedStageSHA256: digest, VerifiedReconciliationSHA256: digest,
				OperatorAccount: "operator@%", RuntimeAccount: "recovery@%", ScyllaAuditor: "auditor",
			},
		},
	}
	tables, err := MySQLExecutionCatalogTables()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionstorage.NewScyllaMySQLFirstWriteGrantManifest(intent, tables); err != nil {
		t.Fatalf("ordinary models no longer satisfy the first-write profile: %v", err)
	}
}
