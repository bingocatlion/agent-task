// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// SealableScyllaCutover validates the exact destination and Owner before the source is sealed.
func (s *Schema) SealableScyllaCutover(ctx context.Context, tenant, operation, targetID, owner string) (storage.ScyllaCutoverTarget, error) {
	var target storage.ScyllaCutoverTarget
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		stage, version, err := s.inspectScyllaStage(ctx, tx)
		if err != nil {
			return err
		}
		if stage.Phase != "staged" || !scyllaStageMatches(stage, tenant, operation, targetID) {
			return errors.New("the PostgreSQL destination is not completely staged for these ScyllaDB coordinates")
		}
		if err := requireScyllaCutoverOwner(ctx, tx, tenant, owner); err != nil {
			return err
		}
		if err := s.verifySealableCutoverContent(ctx, tx, version, stage); err != nil {
			return err
		}
		target = *stage.ScyllaSource
		return nil
	})
	if err != nil {
		return storage.ScyllaCutoverTarget{}, cutoverDatabaseError(err)
	}
	return target, nil
}

// ActivateScyllaCutover grants write authority with a seal read from the live source.
func (s *Schema) ActivateScyllaCutover(ctx context.Context, proof storage.ScyllaCutoverSeal, owner string) (storage.CutoverStage, error) {
	return s.activateScyllaCutoverOn(ctx, s.pool, proof, owner)
}

func (s *Schema) activateScyllaCutoverOn(ctx context.Context, writer transactionStarter, proof storage.ScyllaCutoverSeal,
	owner string,
) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	if !validScyllaSeal(proof) {
		return out, errors.New("a valid ScyllaDB source seal is required")
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		stage, version, err := s.readScyllaActivationStage(ctx, tx, proof, owner)
		if err != nil {
			return err
		}
		if stage.Phase == "active" {
			if !sameScyllaSeal(stage.ScyllaSeal, proof) {
				return errors.New("the existing PostgreSQL activation receipt differs from the ScyllaDB seal")
			}
			out = stage
			return nil
		}
		if stage.Phase != "staged" {
			return errors.New("the PostgreSQL destination is not awaiting activation")
		}
		if err := s.verifySealableCutoverContent(ctx, tx, version, stage); err != nil {
			return err
		}
		if err := removeCutoverTargetFences(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET activated_target_id=target_id,
			source_sealed_at=$1,activated_at=clock_timestamp(),activated_by=session_user,scylla_seal=$2 WHERE id=1`,
			proof.SealedAt.UTC().Truncate(time.Microsecond), proof); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	out, err = recoverTaskCommandReceipt(ctx, s.pool, proof.Operation, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		stage, _, err := s.readScyllaActivationStage(ctx, tx, proof, owner)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		if stage.Phase != "active" || !sameScyllaSeal(stage.ScyllaSeal, proof) {
			return storage.CutoverStage{}, errUnknownTaskCommit
		}
		return stage, checkCutoverTarget(ctx, tx)
	})
	if err != nil {
		return storage.CutoverStage{}, cutoverDatabaseError(err)
	}
	return out, nil
}

func (s *Schema) readScyllaActivationStage(ctx context.Context, tx pgx.Tx, proof storage.ScyllaCutoverSeal,
	owner string,
) (storage.CutoverStage, int, error) {
	var empty storage.CutoverStage
	stage, version, err := s.inspectScyllaStage(ctx, tx)
	if err != nil {
		return empty, 0, err
	}
	coordinate := proof.Target
	if !scyllaStageMatches(stage, coordinate.Tenant, proof.Operation, coordinate.TargetID) || *stage.ScyllaSource != coordinate {
		return empty, 0, errors.New("the staged PostgreSQL destination does not match the ScyllaDB source seal")
	}
	if err := requireScyllaCutoverOwner(ctx, tx, stage.Tenant, owner); err != nil {
		return empty, 0, err
	}
	return stage, version, nil
}

// inspectScyllaStage reads the staged destination only on the current audited schema.
func (s *Schema) inspectScyllaStage(ctx context.Context, tx pgx.Tx) (storage.CutoverStage, int, error) {
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return storage.CutoverStage{}, 0, err
	}
	if status.Version < scyllaCredentialProvenanceVersion || status.Version != status.TargetVersion {
		return storage.CutoverStage{}, 0, errors.New("apply current PostgreSQL migrations before the ScyllaDB write transfer")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	return stage, status.Version, err
}

// scyllaStageMatches binds complete target data to the original operation and destination ID.
func scyllaStageMatches(stage storage.CutoverStage, tenant, operation, targetID string) bool {
	return stage.ScyllaSource != nil && tenant == stage.Tenant && operation == stage.SourceOperation &&
		targetID == stage.TargetID && len(stage.Deferred) == 0
}

// requireScyllaCutoverOwner authenticates the existing migrated Owner without provisioning a replacement.
func requireScyllaCutoverOwner(ctx context.Context, db catalog, tenant, owner string) error {
	if len(owner) < storage.MinScyllaOwnerCredentialLength {
		return claimFault("VALIDATION", "The original ScyllaDB Owner credential is required.")
	}
	digest, err := readRuntimeOwnerDigest(ctx, db, tenant)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(digest), []byte(credentialDigest(owner))) != 1 {
		return claimFault("FORBIDDEN", "Configured Owner credential does not match the staged ScyllaDB tenant.")
	}
	return nil
}

// validScyllaSeal checks immutable source and generation coordinates before activation.
func validScyllaSeal(proof storage.ScyllaCutoverSeal) bool {
	return validScyllaArchiveCoordinates(proof.Target) && identifier.MatchString(proof.Target.TargetID) &&
		identifier.MatchString(proof.Operation) && proof.FreezeGeneration > 0 &&
		proof.SealGeneration > proof.FreezeGeneration && !proof.SealedAt.IsZero()
}

// sameScyllaSeal compares the full source receipt, including its exact time and generations.
func sameScyllaSeal(stored *storage.ScyllaCutoverSeal, proof storage.ScyllaCutoverSeal) bool {
	return stored != nil && stored.Target == proof.Target && stored.Operation == proof.Operation &&
		stored.FreezeGeneration == proof.FreezeGeneration && stored.SealGeneration == proof.SealGeneration &&
		stored.SealedAt.Equal(proof.SealedAt)
}

// readScyllaActivationSeal retains the original sealed identity even if a PostgreSQL
// backup later restores the tenant into a different destination database.
func readScyllaActivationSeal(stage storage.CutoverStage, encoded []byte) (storage.ScyllaCutoverSeal, error) {
	var seal storage.ScyllaCutoverSeal
	if stage.ScyllaSource == nil || stage.Activation == nil || json.Unmarshal(encoded, &seal) != nil || !validScyllaSeal(seal) {
		return seal, errors.New("PostgreSQL ScyllaDB activation has an invalid source seal")
	}
	coordinates := *stage.ScyllaSource
	coordinates.TargetID = seal.Target.TargetID
	if coordinates != seal.Target || seal.Operation != stage.SourceOperation ||
		!seal.SealedAt.UTC().Truncate(time.Microsecond).Equal(stage.Activation.SourceSealedAt) {
		return seal, errors.New("PostgreSQL ScyllaDB activation does not match its durable source seal")
	}
	return seal, nil
}
