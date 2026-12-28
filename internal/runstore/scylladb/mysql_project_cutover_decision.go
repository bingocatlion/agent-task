// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/gocql/gocql"
)

const scyllaCutoverDecisionScope = "isolated-native-issue-runtime-cutover"

type MySQLScyllaCutoverDecision struct {
	Kind                    string                           `json:"kind"`
	Version                 int                              `json:"version"`
	VerifiedInstallSHA256   string                           `json:"verifiedInstallSha256"`
	Installed               MySQLScyllaCutoverInstallReceipt `json:"installed"`
	Plan                    MySQLScyllaCutoverPlan           `json:"plan"`
	DecisionRole            string                           `json:"decisionRole"`
	RuntimeWriterAuthorized bool                             `json:"runtimeWriterAuthorized"`
}

// DecideMySQLScyllaCutover commits the terminal authority while the previous
// stores and maintenance scope are fenced. Without a decision password the
// same command independently verifies the committed bytes with the auditor.
func DecideMySQLScyllaCutover(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword string,
	original, returned *sql.DB, intent MySQLScyllaCutoverIntent, verifiedInstallSHA256, decisionRole, decisionPassword string,
) (MySQLScyllaCutoverDecision, error) {
	var result MySQLScyllaCutoverDecision
	if !validMySQLHistorySHA256(verifiedInstallSHA256) {
		return result, errors.New("ScyllaDB runtime cutover requires the independently verified v29 installation SHA-256")
	}
	phase := scyllaCutoverVerify
	if decisionPassword != "" {
		phase = scyllaCutoverDecide
	}
	err := withMySQLScyllaCutoverEvidence(ctx, candidate, auditorRole, auditorPassword, original, returned, intent,
		phase, decisionRole, decisionPassword, func(ctx context.Context, target *mySQLScyllaTarget, writer *gocql.Session,
			plan MySQLScyllaCutoverPlan, recheck func(context.Context) error,
		) error {
			installed := target.cutoverCatalog.cutoverInstallReceipt(intent.VerifiedPlanSHA256)
			digest, err := hashMySQLScyllaReport(installed)
			if err != nil || digest != verifiedInstallSHA256 {
				return errors.New("ScyllaDB runtime cutover installation differs from the independently verified SHA-256")
			}
			decision := MySQLScyllaCutoverDecision{Kind: "scylladb-mysql-runtime-cutover-authorized", Version: 1,
				VerifiedInstallSHA256: digest, Installed: installed, Plan: plan, DecisionRole: decisionRole, RuntimeWriterAuthorized: true}
			if err := target.confirmCutoverDecision(ctx, writer, decision, recheck); err != nil {
				return err
			}
			result = decision
			return nil
		})
	if err != nil {
		return MySQLScyllaCutoverDecision{}, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) confirmCutoverDecision(ctx context.Context, writer *gocql.Session,
	decision MySQLScyllaCutoverDecision, recheck func(context.Context) error,
) error {
	raw, err := json.Marshal(decision)
	if err != nil {
		return err
	}
	existing, err := target.readCutoverDecision(ctx)
	if err != nil {
		return err
	}
	if len(existing) == 0 && writer != nil {
		if err := target.checkEmptyCutoverJournal(ctx, *target.cutoverCatalog); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		db := catalogDB{session: writer, keyspace: target.candidate.Administrator.Keyspace}
		query := "INSERT INTO " + qualifiedTable(db.keyspace, scyllaProjectCutoverTable) + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
		_, writeErr := db.catalogLWT(ctx, query, scyllaCutoverDecisionScope, raw)
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
		defer cancel()
		existing, err = target.readCutoverDecision(check)
		if err != nil || len(existing) == 0 && writeErr != nil {
			return ErrRunCommitUnknown
		}
	}
	if len(existing) == 0 || !bytes.Equal(existing, raw) {
		return errors.New("ScyllaDB runtime cutover requires its exact immutable terminal decision")
	}
	if err := target.checkCutoverDecisionJournal(ctx, raw); err != nil {
		return err
	}
	if err := recheck(ctx); err != nil {
		return err
	}
	return target.checkCutoverDecisionJournal(ctx, raw)
}

func (target *mySQLScyllaTarget) readCutoverDecision(ctx context.Context) ([]byte, error) {
	var raw []byte
	table := qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectCutoverTable)
	err := target.runs.query(ctx, "SELECT receipt FROM "+table+" WHERE scope=?", scyllaCutoverDecisionScope).
		Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil || len(raw) == 0 || len(raw) > maxRunGraphBytes {
		return nil, errors.New("ScyllaDB runtime cutover could not read its exact terminal decision")
	}
	return raw, nil
}

func (target *mySQLScyllaTarget) checkCutoverDecisionJournal(ctx context.Context, expected []byte) error {
	table := qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectCutoverTable)
	rows := target.runs.query(ctx, "SELECT scope,receipt,TTL(receipt) FROM "+table+" LIMIT 3").Consistency(gocql.LocalQuorum).Iter()
	var scope string
	var raw []byte
	var ttl reverseSourceCell
	var decision, family bool
	const invalid = "ScyllaDB runtime cutover journal has missing, extra, changed or TTL-managed records"
	for rows.Scan(&scope, &raw, &ttl) {
		if ttl.data != nil {
			return errors.Join(errors.New(invalid), rows.Close())
		}
		switch {
		case scope == scyllaCutoverDecisionScope && !decision && bytes.Equal(raw, expected):
			decision = true
		case scope == cutoverFamilyReturnFenceScope && target.allowFamilyReturnFence && !family:
			fence, err := decodeCutoverFamilyReturnFence(raw)
			if err != nil || fence.Keyspace != target.candidate.Administrator.Keyspace || fence.SourceIdentitySHA256 != target.identity ||
				fence.Plan.VerifiedCutoverSHA256 != artifactDigest(append(bytes.Clone(expected), '\n')) {
				return errors.Join(errors.New(invalid), rows.Close())
			}
			family = true
		default:
			return errors.Join(errors.New(invalid), rows.Close())
		}
	}
	if err := rows.Close(); err != nil || !decision {
		return errors.New(invalid)
	}
	return nil
}
