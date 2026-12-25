// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/gocql/gocql"
)

const mySQLScyllaReportApprovalScope = "report-cutover-approval"
const mySQLScyllaReportApprovalKind = "mysql-scylladb-report-cutover-approval"

// MySQLScyllaReportCutoverApproval is the audit input for future activation.
// It records approval of one complete preflight without granting write access.
type MySQLScyllaReportCutoverApproval struct {
	Kind                    string                            `json:"kind"`
	Version                 int                               `json:"version"`
	ApprovedPreflightSHA256 string                            `json:"approvedPreflightSha256"`
	Preflight               MySQLScyllaReportCutoverPreflight `json:"preflight"`
	ApprovedAt              time.Time                         `json:"approvedAt"`
	TargetWriteAuthorized   bool                              `json:"targetWriteAuthorized"`
}

func ApproveMySQLScyllaReportCutover(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, coverage MySQLScyllaFrozenInsightVerification, preflightSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaReportCutoverApproval, error) {
	return checkMySQLScyllaReportCutoverApproval(ctx, candidate, readerPassword, intent, coverage, preflightSHA, openSource, true)
}

func VerifyMySQLScyllaReportCutoverApproval(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, coverage MySQLScyllaFrozenInsightVerification, preflightSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaReportCutoverApproval, error) {
	return checkMySQLScyllaReportCutoverApproval(ctx, candidate, readerPassword, intent, coverage, preflightSHA, openSource, false)
}

func checkMySQLScyllaReportCutoverApproval(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	intent MySQLScyllaHandoffIntent, coverage MySQLScyllaFrozenInsightVerification, preflightSHA string,
	openSource func(context.Context) (*sql.DB, error), publish bool,
) (MySQLScyllaReportCutoverApproval, error) {
	var receipt MySQLScyllaReportCutoverApproval
	if !validMySQLHistorySHA256(preflightSHA) {
		return receipt, errors.New("ScyllaDB report cutover approval requires the exact preflight SHA-256")
	}
	err := withMySQLScyllaReportCutoverPreflight(ctx, candidate, readerPassword, intent, coverage, openSource,
		func(target *mySQLScyllaTarget, preflight MySQLScyllaReportCutoverPreflight, checkSource func(context.Context) error) error {
			digest, err := hashMySQLScyllaReport(preflight)
			if err != nil || digest != preflightSHA {
				return errors.New("ScyllaDB report cutover preflight differs from the approved SHA-256")
			}
			receipt, err = target.readReportCutoverApproval(ctx, preflight, preflightSHA)
			if err != nil || receipt.Kind != "" {
				return err
			}
			if !publish {
				return errors.New("ScyllaDB report cutover approval has not been committed")
			}
			if err := checkSource(ctx); err != nil {
				return err
			}
			receipt, err = target.publishReportCutoverApproval(ctx, preflight, preflightSHA)
			return err
		})
	if err != nil {
		return MySQLScyllaReportCutoverApproval{}, err
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) readReportCutoverApproval(ctx context.Context, expected MySQLScyllaReportCutoverPreflight,
	preflightSHA string,
) (MySQLScyllaReportCutoverApproval, error) {
	var zero, receipt MySQLScyllaReportCutoverApproval
	query := "SELECT receipt FROM " + target.handoffTable() + " WHERE scope=?"
	var raw []byte
	err := target.runs.query(ctx, query, mySQLScyllaReportApprovalScope).Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return zero, nil
	}
	if err != nil {
		return zero, err
	}
	if len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &receipt) != nil || receipt.Kind != mySQLScyllaReportApprovalKind ||
		receipt.Version != 1 || receipt.ApprovedAt.IsZero() || receipt.TargetWriteAuthorized ||
		receipt.ApprovedPreflightSHA256 != preflightSHA || receipt.Preflight != expected {
		return zero, errors.New("ScyllaDB report cutover has a different or invalid approval")
	}
	exact, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(raw, exact) {
		return zero, errors.New("ScyllaDB report cutover approval is not canonical")
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) publishReportCutoverApproval(ctx context.Context, preflight MySQLScyllaReportCutoverPreflight,
	preflightSHA string,
) (MySQLScyllaReportCutoverApproval, error) {
	receipt := MySQLScyllaReportCutoverApproval{Kind: mySQLScyllaReportApprovalKind, Version: 1, Preflight: preflight,
		ApprovedPreflightSHA256: preflightSHA, ApprovedAt: time.Now().UTC().Truncate(time.Millisecond)}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return MySQLScyllaReportCutoverApproval{}, err
	}
	query := "INSERT INTO " + target.handoffTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
	admin := versionedRunsRepo(target.admin, target.candidate.Administrator.Keyspace, catalogMySQLHandoffVersion)
	applied, err := admin.cas(ctx, query, mySQLScyllaReportApprovalScope, raw)
	if applied && err == nil {
		return receipt, nil
	}
	readback, stop := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer stop()
	winner, verifyErr := target.readReportCutoverApproval(readback, preflight, preflightSHA)
	if verifyErr == nil && winner.Kind != "" {
		return winner, nil
	}
	if err == nil && verifyErr != nil {
		return MySQLScyllaReportCutoverApproval{}, verifyErr
	}
	return MySQLScyllaReportCutoverApproval{}, errors.Join(ErrRunCommitUnknown, verifyErr)
}
