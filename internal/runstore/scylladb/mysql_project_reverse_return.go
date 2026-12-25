// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	mySQLReverseReturnScope       = "isolated-settled-project-worker-return-target"
	mySQLReverseReturnBindingKind = "scylladb-mysql-reverse-return-source-binding"
)

type MySQLScyllaReturnSourceBinding struct {
	RecoveryRegistration string                                    `json:"recoveryRegistration,omitempty"`
	Kind                 string                                    `json:"kind"`
	Version              int                                       `json:"version"`
	Scope                string                                    `json:"scope"`
	Target               executionstorage.ScyllaMySQLReturnBinding `json:"target"`
	NativeSnapshotSHA256 string                                    `json:"nativeSnapshotSha256"`
}

// The exact return binding is operation-local. The old source seal and all
// earlier reverse readers continue to reject any unexpected handoff scope.
type mySQLScyllaReturnExpectation struct {
	binding     MySQLScyllaReturnSourceBinding
	sealedFence []byte
	required    bool
}

func scyllaReturnSnapshotVersions(proofFormat int) (format, catalog int) {
	switch proofFormat {
	case 0:
		return mySQLReverseSourceLegacyFormat, mySQLReverseSourceCatalog
	case executionstorage.ScyllaMySQLReverseNativeIssueFormat:
		return executionstorage.ScyllaMySQLReverseNativeIssueFormat, catalogMySQLIssueDispatchVersion
	default:
		return 0, 0
	}
}

func scyllaReturnBindingSnapshotVersions(proofFormat int) (format, catalog int) {
	if proofFormat == executionstorage.ScyllaMySQLReverseInsightFormat {
		return executionstorage.ScyllaMySQLReverseReportFormat, catalogMySQLIssueDispatchVersion
	}
	return scyllaReturnSnapshotVersions(proofFormat)
}

func (binding MySQLScyllaReturnSourceBinding) matchesPlan(plan ScyllaMySQLReversePlan) bool {
	if binding.Target.Source.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
		return plan.Version == executionstorage.ScyllaMySQLReverseInsightFormat &&
			binding.matchesSnapshot(plan.CatalogVersion, executionstorage.ScyllaMySQLReverseReportFormat)
	}
	return binding.matchesSnapshot(plan.CatalogVersion, plan.Version)
}

func (binding MySQLScyllaReturnSourceBinding) matchesSnapshot(catalog, format int) bool {
	wantFormat, wantCatalog := scyllaReturnBindingSnapshotVersions(binding.Target.Source.Format)
	return wantFormat != 0 && binding.Version == wantFormat && format == wantFormat && catalog == wantCatalog
}

func (target *mySQLScyllaTarget) expectMySQLScyllaReturnBinding(ctx context.Context, handoff MySQLScyllaHandoffIntent,
	intent executionstorage.ScyllaMySQLReturnIntent, required bool,
) error {
	raw, err := target.readReverseSourceRecord(ctx)
	if err != nil {
		return errors.New("ScyllaDB reverse handoff requires its exact sealed source receipt")
	}
	binding, err := mySQLScyllaReturnBindingFromFence(raw, handoff, intent)
	if err != nil {
		return err
	}
	expectation := &mySQLScyllaReturnExpectation{binding: binding, required: required}
	if target.restoreCatalog != nil || target.handoff != nil && target.handoff.returnRestorer != "" {
		format, catalog := scyllaReturnBindingSnapshotVersions(binding.Target.Source.Format)
		if !required || target.restoreCatalog == nil || !target.restoreCatalog.matchesSnapshot(catalog, format) ||
			target.handoff == nil || target.handoff.returnRestorer == "" {
			return errors.New("ScyllaDB project restore does not match the exact source binding and audited catalog")
		}
	}
	if binding.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat || binding.Version == executionstorage.ScyllaMySQLReverseReportFormat {
		expectation.sealedFence = bytes.Clone(raw)
	}
	target.returnBinding = expectation
	return nil
}

func mySQLScyllaReturnBindingFromFence(raw []byte, handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent,
) (MySQLScyllaReturnSourceBinding, error) {
	var zero MySQLScyllaReturnSourceBinding
	proof := intent.Stage.Source
	format, catalog := scyllaReturnBindingSnapshotVersions(proof.Format)
	sealed, err := decodeReverseSourceFence(raw, time.Time{}, "")
	if err != nil || format == 0 || sealed.Version != format || sealed.CatalogVersion != catalog ||
		sealed.Handoff != handoff || sealed.AuthorizationSHA256 != proof.AuthorizationSHA256 ||
		sealed.Keyspace != proof.Keyspace || !validMySQLHistorySHA256(sealed.NativeSnapshotSHA256) {
		return zero, errors.New("ScyllaDB reverse handoff source receipt is outside the exact sealed project or format")
	}
	digest, err := hashMySQLScyllaReport(sealed)
	if err != nil || digest != proof.FenceSHA256 {
		return zero, errors.New("ScyllaDB reverse handoff source receipt differs from the approved fence SHA-256")
	}
	return MySQLScyllaReturnSourceBinding{Kind: mySQLReverseReturnBindingKind, Version: sealed.Version,
		Scope: mySQLReverseReturnScope, Target: intent.Binding(), NativeSnapshotSHA256: sealed.NativeSnapshotSHA256}, nil
}

func BindMySQLScyllaReturn(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	original, destination *sql.DB, handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent,
) (MySQLScyllaReturnSourceBinding, error) {
	return bindMySQLScyllaDestination(ctx, candidate, readerPassword, original, destination, handoff, intent, nil)
}

func bindMySQLScyllaDestination(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, original, destination *sql.DB, handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent, recovery *RecoveryRegistration) (MySQLScyllaReturnSourceBinding, error) {
	var result MySQLScyllaReturnSourceBinding
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent); err != nil {
		return result, err
	}
	if original == nil || destination == nil {
		return result, errors.New("ScyllaDB return binding requires exact original MySQL and independently verified candidate connections")
	}
	if recovery != nil {
		if _, err := VerifyScyllaMySQLRecoveryHead(ctx, destination, intent.Stage, intent.VerifiedStageSHA256, intent.VerifiedReconciliationSHA256, recovery.Scope); err != nil {
			return result, err
		}
	} else if err := executionstorage.VerifyScyllaMySQLReturnReady(ctx, destination, intent); err != nil {
		return result, err
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, handoff.Stage.TargetIdentitySHA256)
	if err != nil {
		return result, err
	}
	defer target.close()
	target.handoff = &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent, false); err != nil {
		return result, err
	}
	if recovery != nil {
		digest, err := recovery.digest()
		if err != nil {
			return result, err
		}
		target.returnBinding.binding.RecoveryRegistration = digest
	}
	proof := intent.Stage.Source
	err = target.withReturnReverseRows(ctx, original, handoff, proof,
		func(_ string, input ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
			if input.Plan.SourceSHA256 != proof.SourceSHA256 || input.Plan.NativeEvidenceSHA256 != proof.NativeEvidenceSHA256 {
				return errors.New("ScyllaDB return binding source no longer matches the independently verified typed stage")
			}
			result = target.returnBinding.binding
			if !result.matchesPlan(input.Plan) || input.Plan.NativeSnapshotSHA256 != result.NativeSnapshotSHA256 {
				return errors.New("ScyllaDB return binding snapshot differs from its exact source fence")
			}
			if err := recheck(ctx); err != nil {
				return err
			}
			if err := target.bindMySQLScyllaReturn(ctx, result); err != nil {
				return err
			}
			target.returnBinding.required = true
			return recheck(ctx)
		})
	if err != nil {
		return MySQLScyllaReturnSourceBinding{}, err
	}
	return result, nil
}

func validateMySQLScyllaReturnIntent(candidate MySQLScyllaCandidate, handoff MySQLScyllaHandoffIntent,
	intent executionstorage.ScyllaMySQLReturnIntent,
) error {
	if err := handoff.validateCandidateIdentity(candidate); err != nil {
		return err
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	if !mySQLStageRolePattern.MatchString(intent.ScyllaAuditor) || slices.Contains([]string{
		candidate.Administrator.Username, candidate.Stager, candidate.Reader, handoff.RuntimeRole,
	}, intent.ScyllaAuditor) {
		return errors.New("ScyllaDB reverse handoff requires a distinct source read-only auditor")
	}
	proof := intent.Stage.Source
	expected := intentCandidateSourceProof(handoff, candidate.Administrator.Keyspace, proof.AuthorizationSHA256, proof.FenceSHA256,
		proof.SourceSHA256, proof.NativeEvidenceSHA256)
	expected.Format = proof.Format
	format, _ := scyllaReturnBindingSnapshotVersions(proof.Format)
	if format == 0 || proof != expected || handoff.Stage.ReportHistory != (proof.Format == executionstorage.ScyllaMySQLReverseInsightFormat) {
		return errors.New("ScyllaDB reverse handoff does not match the sealed original project and source keyspace")
	}
	return nil
}

func (target *mySQLScyllaTarget) bindMySQLScyllaReturn(ctx context.Context, binding MySQLScyllaReturnSourceBinding) error {
	raw, err := json.Marshal(binding)
	if err != nil {
		return err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	query := "INSERT INTO " + target.handoffTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
	// Resolve an ambiguous LWT by reading the singleton. Never attempt to
	// rewrite or replace a binding, even on abort.
	_, writeErr := db.catalogLWT(ctx, query, mySQLReverseReturnScope, raw)
	readback, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	existing, readErr := target.readMySQLScyllaReturnBinding(readback)
	if readErr != nil {
		if writeErr != nil {
			return ErrRunCommitUnknown
		}
		return readErr
	}
	if existing != binding {
		return errors.New("ScyllaDB source is already bound to a different MySQL return target or verified reconciliation")
	}
	return nil
}

func (target *mySQLScyllaTarget) readMySQLScyllaReturnBinding(ctx context.Context) (MySQLScyllaReturnSourceBinding, error) {
	var raw []byte
	query := "SELECT receipt FROM " + target.handoffTable() + " WHERE scope=?"
	if err := target.runs.query(ctx, query, mySQLReverseReturnScope).Consistency(gocql.LocalSerial).Scan(&raw); err != nil {
		return MySQLScyllaReturnSourceBinding{}, errors.New("ScyllaDB reverse handoff requires its immutable bound MySQL destination")
	}
	return decodeMySQLScyllaReturnBinding(raw)
}

func decodeMySQLScyllaReturnBinding(raw []byte) (MySQLScyllaReturnSourceBinding, error) {
	var binding MySQLScyllaReturnSourceBinding
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	invalid := errors.New("ScyllaDB reverse handoff has an invalid source binding")
	if len(raw) > maxRunGraphBytes || decoder.Decode(&binding) != nil ||
		binding.Kind != mySQLReverseReturnBindingKind || binding.Scope != mySQLReverseReturnScope ||
		!validMySQLHistorySHA256(binding.NativeSnapshotSHA256) {
		return MySQLScyllaReturnSourceBinding{}, invalid
	}
	format, _ := scyllaReturnBindingSnapshotVersions(binding.Target.Source.Format)
	if format == 0 || binding.Version != format {
		return MySQLScyllaReturnSourceBinding{}, invalid
	}
	if format == executionstorage.ScyllaMySQLReverseNativeIssueFormat || format == executionstorage.ScyllaMySQLReverseReportFormat {
		encoded, err := json.Marshal(binding)
		if err != nil || !bytes.Equal(raw, encoded) {
			return MySQLScyllaReturnSourceBinding{}, invalid
		}
	}
	return binding, nil
}

// WithMySQLScyllaReturnSource connects only as the independent auditor. Even
// the old Scylla DBA must be unable to log in and drained before it succeeds.
func WithMySQLScyllaReturnSource(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string, original *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent,
	consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error,
) error {
	return withReturnSource(ctx, candidate, auditorPassword, original, handoff, intent, nil, consume)
}
func withReturnSource(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string, original *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent, registration *RecoveryRegistration, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent); err != nil {
		return err
	}
	if original == nil || auditorPassword == "" || consume == nil {
		return errors.New("ScyllaDB reverse handoff requires the original frozen MySQL and the dedicated source auditor")
	}
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = intent.ScyllaAuditor, auditorPassword
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		return err
	}
	defer session.Close()
	target := mySQLScyllaTarget{candidate: candidate, admin: session, identity: handoff.Stage.TargetIdentitySHA256,
		runs:    versionedRunsRepo(session, cfg.Keyspace, catalogMySQLHandoffVersion),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: intent.ScyllaAuditor}}
	if err := target.auditHandoff(ctx); err != nil {
		return err
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent, true); err != nil {
		return err
	}
	if registration != nil {
		digest, err := registration.digest()
		if err != nil {
			return err
		}
		target.returnBinding.binding.RecoveryRegistration = digest
	}
	proof := intent.Stage.Source
	return target.withReturnReverseRows(ctx, original, handoff, proof,
		func(originalUUID string, input ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
			binding, err := target.readMySQLScyllaReturnBinding(ctx)
			if err != nil {
				return err
			}
			if binding != target.returnBinding.binding ||
				!binding.matchesPlan(input.Plan) ||
				binding.NativeSnapshotSHA256 != input.Plan.NativeSnapshotSHA256 ||
				input.Plan.SourceSHA256 != proof.SourceSHA256 || input.Plan.NativeEvidenceSHA256 != proof.NativeEvidenceSHA256 {
				return errors.New("ScyllaDB reverse handoff does not match its exact bound destination, snapshot and verified receipts")
			}
			digest, err := hashMySQLScyllaReport(binding)
			if err != nil {
				return err
			}
			return consume(executionstorage.ScyllaMySQLReverseCandidateInput{Proof: proof, OriginalServerUUID: originalUUID,
				NativeSnapshotSHA256: input.Plan.NativeSnapshotSHA256, OriginalSQLSHA256: input.Plan.OriginalSQLSHA256,
				ReportApprovalSHA256: input.Plan.ReportApprovalSHA256, Rows: input.MySQLRows, Native: scyllaReverseNativeInput(input.RequiredNative)}, digest, func(ctx context.Context) error {
				if err := recheck(ctx); err != nil {
					return err
				}
				current, err := target.readMySQLScyllaReturnBinding(ctx)
				if err != nil || current != binding {
					return errors.New("ScyllaDB reverse handoff source binding changed before the MySQL decision")
				}
				return nil
			})
		})
}

func (target *mySQLScyllaTarget) withReturnReverseRows(ctx context.Context, original *sql.DB, handoff MySQLScyllaHandoffIntent,
	proof executionstorage.ScyllaMySQLReverseSourceProof, consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	if proof.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
		return target.withReportReverseRows(ctx, original, handoff, proof.AuthorizationSHA256, proof.FenceSHA256, proof.Format, consume)
	}
	return target.withReverseRows(ctx, original, handoff, proof.AuthorizationSHA256, proof.FenceSHA256, consume)
}
