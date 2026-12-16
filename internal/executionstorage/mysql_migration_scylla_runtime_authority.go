// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/migrations"
	"github.com/go-sql-driver/mysql"
)

const scyllaMySQLRuntimeAuthorityTable = "execution_scylladb_runtime_authority"
const scyllaMySQLRuntimeFirstDispatchTable = "execution_scylladb_runtime_first_dispatch"
const scyllaMySQLRuntimePersistedFenceGrant = "performance_schema.persisted_variables"

var ErrScyllaMySQLRuntimeAuthority = errors.New("SQL 065 requires the exact verified grants, authority, runtime phase and project dispatch evidence")

type ScyllaMySQLRuntimeAuthorityIntent struct {
	Grants              ScyllaMySQLFirstWriteGrantIntent
	VerifiedGrantSHA256 string
	TLSIdentitySHA256   string
}

type ScyllaMySQLRuntimeAuthority struct {
	Kind                    string                   `json:"kind"`
	Version                 int                      `json:"version"`
	State                   string                   `json:"state"`
	Binding                 ScyllaMySQLReturnBinding `json:"binding"`
	VerifiedGrantSHA256     string                   `json:"verifiedGrantSha256"`
	VerifiedDecisionSHA256  string                   `json:"verifiedDecisionSha256"`
	VerifiedBaselineSHA256  string                   `json:"verifiedBaselineSha256"`
	TLSIdentitySHA256       string                   `json:"tlsIdentitySha256"`
	ManifestSHA256          string                   `json:"manifestSha256"`
	SourceBindingSHA256     string                   `json:"sourceBindingSha256"`
	ReleaseSHA256           string                   `json:"releaseSha256"`
	RuntimeWriterAuthorized bool                     `json:"runtimeWriterAuthorized"`
}

type ScyllaMySQLRuntimeFirstDispatch struct {
	AuthoritySHA256 string `json:"authoritySha256"`
	ProjectID       string `json:"projectId"`
	DispatchKey     string `json:"dispatchKey"`
	Fingerprint     string `json:"fingerprint"`
	RunID           string `json:"runId"`
}

func ProcessScyllaMySQLRuntimeAuthority(ctx context.Context, db *sql.DB, i ScyllaMySQLRuntimeAuthorityIntent,
	write bool, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection,
) error {
	if !migrationDigestPattern.MatchString(i.TLSIdentitySHA256) || !migrationDigestPattern.MatchString(i.VerifiedGrantSHA256) || !migrationDigestPattern.MatchString(i.Grants.VerifiedDecisionSHA256) {
		return ErrScyllaMySQLRuntimeAuthority
	}
	ordinary := i.Grants.Ordinary
	manifest, err := newScyllaMySQLFirstWriteGrantManifest(ordinary, i.Grants.CatalogTables, i.Grants.WorkspaceCheckpoints)
	if err != nil {
		return err
	}
	mode := scyllaRecoveryMode{
		readOnly: !write, baseline: &ordinary.Baseline, ordinary: &ordinary,
		firstWrite:       &scyllaFirstWriteOperation{intent: i.Grants, manifest: manifest},
		runtimeAuthority: &i,
	}
	return sanitizeMySQLReverseCandidateError(withScyllaRecovery(ctx, db, ordinary.Baseline.Return, mode, source, use))
}

func checkScyllaMySQLRuntimeAuthorityAccounts(ctx context.Context, q mysqlReverseQueries, op scyllaFirstWriteOperation, write bool) error {
	baseline := op.intent.Ordinary.Baseline
	var err error
	if write {
		err = checkScyllaMySQLActivationAppendAccount(ctx, q, baseline, scyllaMySQLRuntimeAuthorityTable, scyllaFirstWriteMetadataGrant)
	} else {
		err = checkScyllaMySQLFrozenReaderScope(ctx, q, baseline.Return, scyllaFirstWriteMetadataGrant)
	}
	if err != nil {
		return err
	}
	for _, role := range []ScyllaMySQLFirstWriteRoleGrants{op.manifest.API, op.manifest.Worker} {
		if err := checkScyllaFirstWriteRoleGrants(ctx, q, op.manifest.Database, scyllaMySQLAuthorityRoleGrants(role), true); err != nil {
			return err
		}
	}
	return nil
}

func scyllaMySQLAuthorityRoleGrants(role ScyllaMySQLFirstWriteRoleGrants) ScyllaMySQLFirstWriteRoleGrants {
	dispatch := []string{"SELECT"}
	if role.Role == "api" {
		dispatch = []string{"INSERT", "SELECT"}
	}
	role.Tables = append(slices.Clone(role.Tables),
		ScyllaMySQLFirstWriteTableGrant{Table: scyllaMySQLRuntimeAuthorityTable, Privileges: []string{"SELECT"}},
		ScyllaMySQLFirstWriteTableGrant{Table: scyllaMySQLRuntimeFirstDispatchTable, Privileges: dispatch},
		ScyllaMySQLFirstWriteTableGrant{Table: scyllaMySQLRuntimePersistedFenceGrant, Privileges: []string{"SELECT"}})
	return role
}

func makeScyllaMySQLRuntimeAuthority(i ScyllaMySQLRuntimeAuthorityIntent, grant ScyllaMySQLFirstWriteGrantRelease,
	decision ScyllaMySQLOrdinaryReturnDecision,
) (ScyllaMySQLRuntimeAuthority, error) {
	digest, err := mysqlReverseReceiptSHA256(grant)
	if err != nil || digest != i.VerifiedGrantSHA256 || !scyllaMySQLRuntimeSessionJournals(grant, decision, decision.Baseline) {
		return ScyllaMySQLRuntimeAuthority{}, ErrScyllaMySQLRuntimeAuthority
	}
	return ScyllaMySQLRuntimeAuthority{
		Kind: "scylladb-mysql-runtime-authority", Version: 1, State: "authorized",
		Binding: decision.Baseline.Binding, VerifiedGrantSHA256: digest,
		VerifiedDecisionSHA256: grant.VerifiedDecisionSHA256, VerifiedBaselineSHA256: grant.VerifiedBaselineSHA256,
		TLSIdentitySHA256: i.TLSIdentitySHA256, ManifestSHA256: grant.ManifestSHA256, SourceBindingSHA256: decision.Baseline.SourceBindingSHA256,
		ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaRuntimeAuthorityRelease), RuntimeWriterAuthorized: true,
	}, nil
}

func (t *RecoveryTransaction) RecordRuntimeAuthority(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLRuntimeAuthority, error) {
	var zero ScyllaMySQLRuntimeAuthority
	if t.firstWrite == nil || t.runtimeAuthority == nil {
		return zero, ErrScyllaMySQLRuntimeAuthority
	}
	grant, err := t.RecordFirstWriteGrantRelease(ctx, head, session)
	if err != nil {
		return zero, err
	}
	checkGrants := t.checkDecisionJournals
	var decision ScyllaMySQLOrdinaryReturnDecision
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLOrdinaryReturnTable, &decision)
	if err != nil || !found {
		return zero, ErrScyllaMySQLRuntimeAuthority
	}
	want, err := makeScyllaMySQLRuntimeAuthority(*t.runtimeAuthority, grant, decision)
	if err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLRuntimeDispatchEmpty(ctx, t.tx); err != nil {
		return zero, err
	}
	var stored ScyllaMySQLRuntimeAuthority
	found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLRuntimeAuthorityTable, &stored)
	if err != nil {
		return zero, err
	}
	if !found && !t.readOnly {
		if err := t.check(ctx); err != nil {
			return zero, err
		}
		if err := t.insert(ctx, scyllaMySQLRuntimeAuthorityTable, want); err != nil {
			return zero, err
		}
		found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLRuntimeAuthorityTable, &stored)
	}
	if err != nil || !found || stored != want {
		return zero, ErrScyllaMySQLRuntimeAuthority
	}
	t.checkDecisionJournals = func(ctx context.Context) error {
		if err := checkGrants(ctx); err != nil {
			return err
		}
		var actual ScyllaMySQLRuntimeAuthority
		found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLRuntimeAuthorityTable, &actual)
		if err != nil || !found || actual != want {
			return ErrScyllaMySQLRuntimeAuthority
		}
		return checkScyllaMySQLRuntimeDispatchEmpty(ctx, t.tx)
	}
	return stored, nil
}

func checkScyllaMySQLRuntimeDispatchEmpty(ctx context.Context, q mysqlReverseQueries) error {
	var first ScyllaMySQLRuntimeFirstDispatch
	found, err := readStrictMongoMySQLReverseReceipt(ctx, q, scyllaMySQLRuntimeFirstDispatchTable, &first)
	if err != nil || found {
		return ErrScyllaMySQLRuntimeAuthority
	}
	return nil
}

// RecordScyllaMySQLRuntimeDispatch records a new keyed dispatch in its own
// transaction. A failed business write rolls back this receipt with the Run.
func RecordScyllaMySQLRuntimeDispatch(ctx context.Context, tx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, first ScyllaMySQLRuntimeFirstDispatch) error {
	body, err := json.Marshal(first)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLRuntimeFirstDispatchTable+` (slot,receipt)
		SELECT 1,CAST(? AS JSON) WHERE NOT EXISTS (SELECT 1 FROM `+scyllaMySQLRuntimeFirstDispatchTable+` WHERE slot=1)`, string(body))
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return nil
	}
	return err
}
