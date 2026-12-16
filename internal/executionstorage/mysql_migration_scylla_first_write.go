// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"reflect"

	"agentflow/internal/domain"
	"agentflow/migrations"
)

var errFirstWriteGrantRelease = errors.New("SQL 064 requires the exact verified SQL 063 decision, persistent fences and exact locked API and Worker grants")

type ScyllaMySQLFirstWriteGrantIntent struct {
	Ordinary               ScyllaMySQLOrdinaryReturnIntent
	VerifiedDecisionSHA256 string
	CatalogTables          []string
	WorkspaceCheckpoints   bool
}

type ScyllaMySQLFirstWriteGrantRelease struct {
	Kind                    string                             `json:"kind"`
	Version                 int                                `json:"version"`
	State                   string                             `json:"state"`
	VerifiedDecisionSHA256  string                             `json:"verifiedDecisionSha256"`
	VerifiedBaselineSHA256  string                             `json:"verifiedBaselineSha256"`
	ManifestSHA256          string                             `json:"manifestSha256"`
	Manifest                ScyllaMySQLFirstWriteGrantManifest `json:"manifest"`
	ReleaseSHA256           string                             `json:"releaseSha256"`
	RuntimeWriterAuthorized bool                               `json:"runtimeWriterAuthorized"`
}

type ScyllaMySQLFirstWriteGrantPlan struct {
	Kind                   string                             `json:"kind"`
	Version                int                                `json:"version"`
	VerifiedDecisionSHA256 string                             `json:"verifiedDecisionSha256"`
	ManifestSHA256         string                             `json:"manifestSha256"`
	Manifest               ScyllaMySQLFirstWriteGrantManifest `json:"manifest"`
}

// PlanScyllaMySQLFirstWriteGrants accepts the readback of a frozen SQL 063
// decision. It can be used before anyone grants the locked accounts access.
func PlanScyllaMySQLFirstWriteGrants(i ScyllaMySQLFirstWriteGrantIntent, decision ScyllaMySQLOrdinaryReturnDecision) (ScyllaMySQLFirstWriteGrantPlan, error) {
	manifest, err := newScyllaMySQLFirstWriteGrantManifest(i.Ordinary, i.CatalogTables, i.WorkspaceCheckpoints)
	if err != nil {
		return ScyllaMySQLFirstWriteGrantPlan{}, err
	}
	proof, err := makeScyllaMySQLFirstWriteGrantRelease(scyllaFirstWriteOperation{intent: i, manifest: manifest}, decision)
	if err != nil {
		return ScyllaMySQLFirstWriteGrantPlan{}, err
	}
	return ScyllaMySQLFirstWriteGrantPlan{
		Kind: "scylladb-mysql-first-write-grant-plan", Version: 1, VerifiedDecisionSHA256: proof.VerifiedDecisionSHA256,
		ManifestSHA256: proof.ManifestSHA256, Manifest: proof.Manifest,
	}, nil
}

type scyllaFirstWriteOperation struct {
	intent   ScyllaMySQLFirstWriteGrantIntent
	manifest ScyllaMySQLFirstWriteGrantManifest
}

// ProcessScyllaMySQLFirstWriteGrantRelease commits or independently verifies
// the bounded grants while both runtime accounts are still locked. Neither
// operation authorizes startup, and neither changes accounts or grants.
func ProcessScyllaMySQLFirstWriteGrantRelease(ctx context.Context, db *sql.DB, i ScyllaMySQLFirstWriteGrantIntent,
	write bool, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection,
) error {
	if !migrationDigestPattern.MatchString(i.VerifiedDecisionSHA256) {
		return errFirstWriteGrantRelease
	}
	manifest, err := newScyllaMySQLFirstWriteGrantManifest(i.Ordinary, i.CatalogTables, i.WorkspaceCheckpoints)
	if err != nil {
		return err
	}
	mode := scyllaRecoveryMode{
		readOnly: !write, baseline: &i.Ordinary.Baseline, ordinary: &i.Ordinary,
		firstWrite: &scyllaFirstWriteOperation{intent: i, manifest: manifest},
	}
	return sanitizeMySQLReverseCandidateError(withScyllaRecovery(ctx, db, i.Ordinary.Baseline.Return, mode, source, use))
}

func checkScyllaMySQLFirstWriteGrantAccounts(ctx context.Context, q mysqlReverseQueries, op scyllaFirstWriteOperation, write bool) error {
	baseline := op.intent.Ordinary.Baseline
	var err error
	if write {
		err = checkScyllaMySQLActivationAppendAccount(ctx, q, baseline, scyllaMySQLFirstWriteTable, scyllaFirstWriteMetadataGrant)
	} else {
		err = checkScyllaMySQLFrozenReaderScope(ctx, q, baseline.Return, scyllaFirstWriteMetadataGrant)
	}
	if err != nil {
		return err
	}
	for _, role := range []ScyllaMySQLFirstWriteRoleGrants{op.manifest.API, op.manifest.Worker} {
		if err := checkScyllaFirstWriteRoleGrants(ctx, q, op.manifest.Database, role, false); err != nil {
			return err
		}
	}
	return nil
}

func makeScyllaMySQLFirstWriteGrantRelease(op scyllaFirstWriteOperation, decision ScyllaMySQLOrdinaryReturnDecision) (ScyllaMySQLFirstWriteGrantRelease, error) {
	digest, err := mysqlReverseReceiptSHA256(decision)
	if err != nil || digest != op.intent.VerifiedDecisionSHA256 || decision.RuntimeWriterAuthorized ||
		decision.Kind != "scylladb-mysql-ordinary-return-decision" || decision.Version != 1 || decision.State != "prepared" ||
		decision.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaOrdinaryReturnRelease) ||
		decision.Baseline.Binding != op.intent.Ordinary.Baseline.Return.Binding() ||
		decision.ProspectiveAPI != op.manifest.API.Account || decision.Baseline.ProspectiveRuntime != op.manifest.Worker.Account {
		return ScyllaMySQLFirstWriteGrantRelease{}, errFirstWriteGrantRelease
	}
	grantsSHA, err := mysqlReverseReceiptSHA256(op.manifest)
	if err != nil {
		return ScyllaMySQLFirstWriteGrantRelease{}, err
	}
	return ScyllaMySQLFirstWriteGrantRelease{
		Kind: "scylladb-mysql-first-write-grants", Version: 1, State: "grants-verified",
		VerifiedDecisionSHA256: digest, VerifiedBaselineSHA256: decision.VerifiedBaselineSHA256,
		ManifestSHA256: grantsSHA, Manifest: op.manifest, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaFirstWriteGrantsRelease),
	}, nil
}

func (t *RecoveryTransaction) RecordFirstWriteGrantRelease(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLFirstWriteGrantRelease, error) {
	var zero, stored ScyllaMySQLFirstWriteGrantRelease
	if t.firstWrite == nil {
		return zero, errFirstWriteGrantRelease
	}
	decision, err := t.ordinaryReturnDecision(ctx, head, session)
	if err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLOrdinaryReturnJournals(ctx, t.tx, decision); err != nil {
		return zero, err
	}
	want, err := makeScyllaMySQLFirstWriteGrantRelease(*t.firstWrite, decision)
	if err != nil {
		return zero, err
	}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLFirstWriteTable, &stored)
	if err != nil {
		return zero, err
	}
	if !found && !t.readOnly && t.runtimeAuthority == nil {
		if err := t.check(ctx); err != nil {
			return zero, err
		}
		if err := t.insert(ctx, scyllaMySQLFirstWriteTable, want); err != nil {
			return zero, err
		}
		found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLFirstWriteTable, &stored)
	}
	if err != nil {
		return zero, err
	}
	if !found || !reflect.DeepEqual(stored, want) {
		return zero, errFirstWriteGrantRelease
	}
	t.checkDecisionJournals = func(ctx context.Context) error {
		if err := checkScyllaMySQLOrdinaryReturnJournals(ctx, t.tx, decision); err != nil {
			return err
		}
		var release ScyllaMySQLFirstWriteGrantRelease
		found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLFirstWriteTable, &release)
		if err != nil {
			return err
		}
		if !found || !reflect.DeepEqual(release, want) {
			return errFirstWriteGrantRelease
		}
		return nil
	}
	t.complete = true
	return stored, nil
}
