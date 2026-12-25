// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	mySQLReverseSourceScope        = "isolated-settled-project-worker-reverse-source"
	mySQLReverseSourceKind         = "scylladb-mysql-reverse-source-fence"
	mySQLReverseSourceCatalog      = 25
	mySQLReverseSourceLegacyFormat = 1
)

type MySQLScyllaReverseSourceReceipt struct {
	Kind                   string                   `json:"kind"`
	Version                int                      `json:"version"`
	Scope                  string                   `json:"scope"`
	Handoff                MySQLScyllaHandoffIntent `json:"handoff"`
	AuthorizationSHA256    string                   `json:"authorizationSha256"`
	Keyspace               string                   `json:"keyspace"`
	CatalogVersion         int                      `json:"catalogVersion"`
	Tables                 int                      `json:"tables"`
	Rows                   int                      `json:"rows"`
	NativeSnapshotSHA256   string                   `json:"nativeSnapshotSha256"`
	SealedAt               time.Time                `json:"sealedAt"`
	ReportApprovalSHA256   string                   `json:"reportApprovalSha256,omitempty"`
	OriginalSQLSHA256      string                   `json:"originalSqlSha256,omitempty"`
	OriginalDeliverySHA256 string                   `json:"originalDeliverySha256,omitempty"`
}

// SealMySQLScyllaReverseSource requires the operator to stop the Worker,
// retire and drain its credentials, and keep the DBA out of the data path.
// Only the immutable reverse decision is written. MySQL stays frozen.
func SealMySQLScyllaReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
) (MySQLScyllaReverseSourceReceipt, error) {
	return checkMySQLScyllaReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization, "", mySQLReverseSourceLegacyFormat)
}

// SealMySQLScyllaIssueDispatchReverseSource seals the v26 Issue dispatch
// candidate only after its full original-baseline projection succeeds.
func SealMySQLScyllaIssueDispatchReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
) (MySQLScyllaReverseSourceReceipt, error) {
	return checkMySQLScyllaReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization, "", executionstorage.ScyllaMySQLReverseIssueDispatchFormat)
}

// SealMySQLScyllaNativeIssueReverseSource seals the v26 Issue dispatch
// candidate after validating both original and settled native Issue history.
func SealMySQLScyllaNativeIssueReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization string,
) (MySQLScyllaReverseSourceReceipt, error) {
	return checkMySQLScyllaReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization, "", executionstorage.ScyllaMySQLReverseNativeIssueFormat)
}

// VerifyMySQLScyllaReverseSource independently reproduces the native snapshot
// with the read-only reader. The DBA session is used to check source isolation.
func VerifyMySQLScyllaReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string,
) (MySQLScyllaReverseSourceReceipt, error) {
	if !validMySQLHistorySHA256(sealSHA256) {
		return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB reverse source verification requires the exact sealed receipt SHA-256")
	}
	return checkMySQLScyllaReverseSource(ctx, candidate, readerPassword, mysql, intent, authorization, sealSHA256, 0)
}

func checkMySQLScyllaReverseSource(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, sealSHA256 string, sealFormat int,
) (MySQLScyllaReverseSourceReceipt, error) {
	var zero MySQLScyllaReverseSourceReceipt
	if intent.Stage.ReportHistory {
		return zero, errors.New("ScyllaDB report handoff requires a report-aware reverse source format")
	}
	if err := intent.validateCandidate(candidate); err != nil {
		return zero, err
	}
	if mysql == nil || !validMySQLHistorySHA256(authorization) {
		return zero, errors.New("ScyllaDB reverse source requires the original frozen MySQL and the exact authorization receipt SHA-256")
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return zero, err
	}
	defer target.close()
	target.handoff = &mySQLScyllaHandoffRoles{runtime: intent.RuntimeRole, retiredRuntime: true}
	var result MySQLScyllaReverseSourceReceipt
	if sealFormat == executionstorage.ScyllaMySQLReverseIssueDispatchFormat || sealFormat == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		err = executionstorage.WithMySQLMongoReverseBaselineWithIssueDispatch(ctx, mysql, intent.sourceBinding(),
			func(_ string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
				checkSource func(context.Context) error,
			) error {
				if original.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion {
					return errors.New("ScyllaDB v26 reverse source seal requires the exact original MySQL Issue dispatch export")
				}
				preflight := func(ctx context.Context, prospective MySQLScyllaReverseSourceReceipt) error {
					digest, err := hashMySQLScyllaReport(prospective)
					if err != nil {
						return err
					}
					_, err = target.collectScyllaReverseRowsForFormat(ctx, prospective, digest, original, baseline, sealFormat)
					return err
				}
				var err error
				result, err = target.sealOrVerifyReverseSourceWithPreflight(ctx, intent, authorization, sealSHA256, sealFormat, checkSource, preflight)
				return err
			})
	} else {
		err = executionstorage.WithMySQLMongoHandoffSourceWithIssueDispatch(ctx, mysql, intent.sourceBinding(), true,
			func(original executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
				if sealFormat == mySQLReverseSourceLegacyFormat && original.Plan.Version != executionstorage.MySQLMongoProjectExportVersion {
					return errors.New("ScyllaDB Issue dispatch reverse source requires an explicit v26 seal format")
				}
				var err error
				result, err = target.sealOrVerifyReverseSourceWithPreflight(ctx, intent, authorization, sealSHA256, sealFormat, checkSource, nil)
				return err
			})
	}
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) requireReverseSourceUnsealed(ctx context.Context) error {
	_, err := target.readReverseSourceRecord(ctx)
	if !errors.Is(err, gocql.ErrNotFound) {
		return errors.New("ScyllaDB candidate Worker startup is closed by its reverse source fence or an unavailable fence read")
	}
	return nil
}

func (target *mySQLScyllaTarget) readReverseSourceRecord(ctx context.Context) ([]byte, error) {
	var raw []byte
	query := "SELECT receipt FROM " + target.handoffTable() + " WHERE scope=?"
	err := target.runs.query(ctx, query, mySQLReverseSourceScope).Consistency(gocql.LocalSerial).Scan(&raw)
	return raw, err
}

func (target *mySQLScyllaTarget) sealOrVerifyReverseSource(ctx context.Context, intent MySQLScyllaHandoffIntent,
	authorization, sealSHA256 string, seal bool, checkSource func(context.Context) error,
) (MySQLScyllaReverseSourceReceipt, error) {
	sealFormat := 0
	if seal {
		sealFormat = mySQLReverseSourceLegacyFormat
	}
	return target.sealOrVerifyReverseSourceWithPreflight(ctx, intent, authorization, sealSHA256, sealFormat, checkSource, nil)
}

func (target *mySQLScyllaTarget) sealOrVerifyReverseSourceWithPreflight(ctx context.Context, intent MySQLScyllaHandoffIntent,
	authorization, sealSHA256 string, sealFormat int, checkSource func(context.Context) error,
	preflight func(context.Context, MySQLScyllaReverseSourceReceipt) error,
) (MySQLScyllaReverseSourceReceipt, error) {
	var zero MySQLScyllaReverseSourceReceipt
	raw, err := target.readReverseSourceRecord(ctx)
	switch {
	case errors.Is(err, gocql.ErrNotFound):
		if sealFormat == 0 {
			return zero, errors.New("ScyllaDB reverse source fence was not sealed")
		}
	case err != nil:
		return zero, errors.New("could not read the ScyllaDB reverse source fence serially")
	}
	hasFence := err == nil
	handoff, err := target.readHandoff(ctx)
	if err != nil {
		return zero, err
	}
	digest, err := hashMySQLScyllaReport(handoff)
	if err != nil || !handoff.RuntimeWriterAuthorized || handoff.Intent != intent || digest != authorization {
		return zero, errors.New("ScyllaDB reverse source requires the exact authorized handoff receipt")
	}
	stage, _, _, err := target.checkStageReceipt(ctx, intent)
	if err != nil {
		return zero, err
	}
	var stored MySQLScyllaReverseSourceReceipt
	format := sealFormat
	if hasFence {
		stored, err = decodeReverseSourceFence(raw, handoff.DecidedAt, sealSHA256)
		if err != nil {
			return zero, err
		}
		if format != 0 && format != stored.Version {
			return zero, errors.New("ScyllaDB reverse source is already sealed under a different format")
		}
		format = stored.Version
	}
	report := handoff.ReportCutover
	if (format == executionstorage.ScyllaMySQLReverseReportFormat) != (report != nil) ||
		(report != nil && (target.reportReverse == nil || *target.reportReverse != *report)) {
		return zero, errors.New("ScyllaDB reverse source format differs from its classified handoff authorization")
	}
	version, err := reverseSourceCatalogForFormat(stage.Version, format)
	if err != nil {
		return zero, err
	}
	if !hasFence && version == catalogMySQLIssueDispatchVersion && preflight == nil {
		return zero, errors.New("ScyllaDB Issue dispatch reverse source requires an explicit seal format and validated projection")
	}
	tables, err := reverseSourceTablesForCatalog(version)
	if err != nil {
		return zero, err
	}
	result, err := target.readOfflineReverseSnapshot(ctx, intent.Stage.ProjectID, version, format, tables)
	if err != nil {
		return zero, err
	}
	result.Handoff, result.AuthorizationSHA256 = intent, authorization
	if report != nil {
		result.ReportApprovalSHA256 = report.ApprovalSHA256
		result.OriginalSQLSHA256 = report.Approval.Preflight.OriginalSQLSHA256
		result.OriginalDeliverySHA256 = report.Approval.Preflight.OriginalDeliverySHA256
	}
	if err := checkSource(ctx); err != nil {
		return zero, err
	}
	if !hasFence {
		result.SealedAt = time.Now().UTC().Truncate(time.Millisecond)
		if result.SealedAt.Before(handoff.DecidedAt) {
			return zero, errors.New("ScyllaDB reverse source fence clock predates authorization")
		}
		if preflight != nil {
			if err := preflight(ctx, result); err != nil {
				return zero, fmt.Errorf("validate ScyllaDB reverse source format %d projection before sealing: %w", format, err)
			}
			confirmed, err := target.readOfflineReverseSnapshot(ctx, intent.Stage.ProjectID, version, format, tables)
			if err != nil {
				return zero, err
			}
			if confirmed.NativeSnapshotSHA256 != result.NativeSnapshotSHA256 || confirmed.Rows != result.Rows {
				return zero, errors.New("ScyllaDB reverse source snapshot changed during typed projection preflight")
			}
			if err := checkSource(ctx); err != nil {
				return zero, err
			}
		}
		raw, err = target.insertReverseSourceRecord(ctx, result)
		if err != nil {
			return zero, err
		}
		stored, err = decodeReverseSourceFence(raw, handoff.DecidedAt, sealSHA256)
		if err != nil {
			return zero, err
		}
	}
	result.SealedAt = stored.SealedAt
	if stored != result {
		return zero, errors.New("ScyllaDB reverse source snapshot or exact fence intent changed after sealing")
	}
	if !hasFence {
		// Keep the fence even if a post-commit check fails. A retry can only
		// verify the existing decision against the actual offline snapshot.
		after, err := target.readOfflineReverseSnapshot(ctx, intent.Stage.ProjectID, version, format, tables)
		if err != nil {
			return zero, err
		}
		if after.NativeSnapshotSHA256 != stored.NativeSnapshotSHA256 || after.Rows != stored.Rows {
			return zero, errors.New("ScyllaDB reverse source snapshot changed during fence commit")
		}
	}
	if err := checkSource(ctx); err != nil {
		return zero, err
	}
	return stored, nil
}

func reverseSourceCatalogForFormat(exportVersion, format int) (int, error) {
	if exportVersion == executionstorage.MySQLMongoProjectExportVersion && format == mySQLReverseSourceLegacyFormat {
		return mySQLReverseSourceCatalog, nil
	}
	if exportVersion == executionstorage.MySQLMongoIssueDispatchExportVersion &&
		(format == executionstorage.ScyllaMySQLReverseIssueDispatchFormat || format == executionstorage.ScyllaMySQLReverseNativeIssueFormat ||
			format == executionstorage.ScyllaMySQLReverseReportFormat) {
		return catalogMySQLIssueDispatchVersion, nil
	}
	return 0, errors.New("ScyllaDB reverse source format does not match the original staged export version")
}

func decodeReverseSourceFence(raw []byte, authorizedAt time.Time, sha string) (MySQLScyllaReverseSourceReceipt, error) {
	var stored MySQLScyllaReverseSourceReceipt
	if len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &stored) != nil ||
		stored.Kind != mySQLReverseSourceKind || stored.Scope != mySQLReverseSourceScope ||
		stored.SealedAt.IsZero() || stored.SealedAt.Before(authorizedAt) {
		return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB reverse source has an invalid immutable fence record")
	}
	report := stored.Version == executionstorage.ScyllaMySQLReverseReportFormat
	if report && (!stored.Handoff.Stage.ReportHistory || !validMySQLHistorySHA256(stored.ReportApprovalSHA256) ||
		!validMySQLHistorySHA256(stored.OriginalSQLSHA256) ||
		(stored.OriginalDeliverySHA256 != "" && !validMySQLHistorySHA256(stored.OriginalDeliverySHA256))) ||
		!report && (stored.Handoff.Stage.ReportHistory || stored.ReportApprovalSHA256 != "" || stored.OriginalSQLSHA256 != "" ||
			stored.OriginalDeliverySHA256 != "") {
		return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB reverse source has an invalid report baseline")
	}
	if report || stored.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		encoded, err := json.Marshal(stored)
		if err != nil || !bytes.Equal(raw, encoded) {
			return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB native Issue reverse source fence is not canonically encoded")
		}
	}
	if sha != "" {
		digest, err := hashMySQLScyllaReport(stored)
		if err != nil || digest != sha {
			return MySQLScyllaReverseSourceReceipt{}, errors.New("ScyllaDB reverse source fence receipt differs from its supplied SHA-256")
		}
	}
	return stored, nil
}

func (target *mySQLScyllaTarget) insertReverseSourceRecord(ctx context.Context,
	receipt MySQLScyllaReverseSourceReceipt,
) ([]byte, error) {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	// Reuse the v24 guard table but keep the original authorization immutable.
	// The authorized role has SELECT only on this table, so a recreated login
	// still observes the separate, irreversible reverse fence at startup.
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	query := "INSERT INTO " + target.handoffTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
	applied, err := db.catalogLWT(ctx, query, mySQLReverseSourceScope, raw)
	if err == nil && applied {
		return raw, nil
	}
	readback, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	if winner, readErr := target.readReverseSourceRecord(readback); readErr == nil {
		return winner, nil
	}
	return nil, ErrRunCommitUnknown
}
