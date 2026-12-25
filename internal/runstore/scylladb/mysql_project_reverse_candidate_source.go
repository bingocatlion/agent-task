// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"
)

func (intent MySQLScyllaHandoffIntent) ReverseCandidateIntent(target executionstorage.MySQLReverseCandidate,
	keyspace, authorization, fence, typed, native string,
) (executionstorage.ScyllaMySQLReverseCandidateIntent, error) {
	return intent.ReverseCandidateIntentForFormat(target, keyspace, authorization, fence, typed, native, 0)
}

// ReverseCandidateIntentForFormat binds the operator-selected typed contract
// to the same authorization and source fence as the legacy reverse path.
func (intent MySQLScyllaHandoffIntent) ReverseCandidateIntentForFormat(target executionstorage.MySQLReverseCandidate,
	keyspace, authorization, fence, typed, native string, format int,
) (executionstorage.ScyllaMySQLReverseCandidateIntent, error) {
	var zero executionstorage.ScyllaMySQLReverseCandidateIntent
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if intent.Stage.ReportHistory != executionstorage.IsScyllaMySQLReverseReportFormat(format) {
		return zero, errors.New("ScyllaDB reverse candidate format does not match the original report handoff")
	}
	result := executionstorage.ScyllaMySQLReverseCandidateIntent{Candidate: target,
		Source: intentCandidateSourceProof(intent, keyspace, authorization, fence, typed, native)}
	result.Source.Format = format
	return result, result.Validate()
}

func intentCandidateSourceProof(intent MySQLScyllaHandoffIntent, keyspace, authorization, fence, typed, native string,
) executionstorage.ScyllaMySQLReverseSourceProof {
	stage := intent.Stage
	return executionstorage.ScyllaMySQLReverseSourceProof{ProjectID: stage.ProjectID, ForwardBatchID: stage.BatchID, Keyspace: keyspace,
		OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256, OriginalMySQLSHA256: stage.SourceSHA256,
		ScyllaCandidateSHA256: stage.TargetIdentitySHA256, AuthorizationSHA256: authorization, FenceSHA256: fence,
		SourceSHA256: typed, NativeEvidenceSHA256: native}
}

func WithScyllaMySQLReverseCandidateSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	handoff MySQLScyllaHandoffIntent, proof executionstorage.ScyllaMySQLReverseSourceProof,
	consume func(executionstorage.ScyllaMySQLReverseCandidateInput, func(context.Context) error) error,
) error {
	var format int
	switch proof.Format {
	case 0:
		format = mySQLReverseSourceLegacyFormat
	case executionstorage.ScyllaMySQLReverseIssueDispatchFormat, executionstorage.ScyllaMySQLReverseNativeIssueFormat,
		executionstorage.ScyllaMySQLReverseReportFormat, executionstorage.ScyllaMySQLReverseInsightFormat:
		format = proof.Format
	default:
		return errors.New("unsupported ScyllaDB reverse stage source format")
	}
	keyspace := candidate.Administrator.Keyspace
	expected := intentCandidateSourceProof(handoff, keyspace, proof.AuthorizationSHA256, proof.FenceSHA256, proof.SourceSHA256, proof.NativeEvidenceSHA256)
	expected.Format = proof.Format
	if proof != expected {
		return errors.New("ScyllaDB reverse stage request does not match the original authorized handoff and source keyspace")
	}
	accept := func(originalUUID string, input ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
		if input.Plan.Version != format {
			return errors.New("ScyllaDB reverse stage format differs from the exact typed source plan")
		}
		if input.Plan.SourceSHA256 != proof.SourceSHA256 || input.Plan.NativeEvidenceSHA256 != proof.NativeEvidenceSHA256 {
			return errors.New("ScyllaDB reverse stage source differs from the exact typed history or native evidence SHA-256")
		}
		return consume(executionstorage.ScyllaMySQLReverseCandidateInput{Proof: proof, OriginalServerUUID: originalUUID,
			NativeSnapshotSHA256: input.Plan.NativeSnapshotSHA256, OriginalSQLSHA256: input.Plan.OriginalSQLSHA256,
			ReportApprovalSHA256: input.Plan.ReportApprovalSHA256, Rows: input.MySQLRows, Native: scyllaReverseNativeInput(input.RequiredNative)}, recheck)
	}
	if executionstorage.IsScyllaMySQLReverseReportFormat(format) {
		return withScyllaMySQLReportReverseRows(ctx, candidate, readerPassword, mysql, handoff, proof.AuthorizationSHA256, proof.FenceSHA256, format, accept)
	}
	return withScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, handoff, proof.AuthorizationSHA256, proof.FenceSHA256, accept)
}

func scyllaReverseNativeInput(rows []ScyllaMySQLReverseNativeRow) []executionstorage.ScyllaMySQLNativeRow {
	out := make([]executionstorage.ScyllaMySQLNativeRow, len(rows))
	for i, row := range rows {
		out[i] = executionstorage.ScyllaMySQLNativeRow(row)
	}
	return out
}
