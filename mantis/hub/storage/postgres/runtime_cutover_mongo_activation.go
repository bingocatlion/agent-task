// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// ActivateMongoCutover commits the seal read by the operator from the original
// source. Replay must use the same seal and the original destination database.
func (s *Schema) ActivateMongoCutover(ctx context.Context, proof storage.MongoCutoverSeal, owner string,
	image storage.RuntimeArchive) (storage.CutoverStage, error) {
	return s.activateMongoCutoverOn(ctx, s.pool, proof, owner, image)
}

func (s *Schema) activateMongoCutoverOn(ctx context.Context, writer transactionStarter, proof storage.MongoCutoverSeal,
	owner string, image storage.RuntimeArchive,
) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	if !proof.Valid() || len(owner) < 16 || image.Tenant != proof.Tenant ||
		!validMongoStageImage(image, proof.Operation, proof.ManifestSHA256, proof.Source) {
		return out, claimFault("VALIDATION", "Supply the live MongoDB source seal and its authenticated frozen backup.")
	}
	plan, err := prepareMongoStage(image)
	if err != nil {
		return out, err
	}
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		stage, version, err := s.readMongoActivationStage(ctx, tx, proof, owner)
		if err != nil {
			return err
		}
		if stage.Phase == "active" && stage.MongoSeal != nil && sameMongoSeal(*stage.MongoSeal, proof) {
			out = stage
			return nil
		}
		if stage.Phase != "staged" {
			return claimFault("TARGET_MISMATCH", "The PostgreSQL target does not have the matching activation state.")
		}
		if err := lockReturnBusinessWrites(ctx, tx, true); err != nil {
			return err
		}
		if err := s.verifyMongoStageContent(ctx, tx, version, stage, plan); err != nil {
			return err
		}
		if err := removeCutoverTargetFences(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET activated_target_id=target_id,
			source_sealed_at=$1,activated_at=clock_timestamp(),activated_by=session_user,mongo_seal=$2 WHERE id=1`, proof.SealedAt.UTC(), proof); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	out, err = recoverTaskCommandReceipt(ctx, s.pool, proof.Operation, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		stage, _, err := s.readMongoActivationStage(ctx, tx, proof, owner)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		if stage.Phase != "active" || stage.MongoSeal == nil || !sameMongoSeal(*stage.MongoSeal, proof) {
			return storage.CutoverStage{}, errUnknownTaskCommit
		}
		return stage, checkCutoverTarget(ctx, tx)
	})
	if err != nil {
		return storage.CutoverStage{}, cutoverDatabaseError(err)
	}
	return out, nil
}

func (s *Schema) readMongoActivationStage(ctx context.Context, tx pgx.Tx, proof storage.MongoCutoverSeal,
	owner string,
) (storage.CutoverStage, int, error) {
	var empty storage.CutoverStage
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return empty, 0, err
	}
	if status.Version < mongoCutoverActivationVersion || status.Version != status.TargetVersion {
		return empty, 0, claimFault("TARGET_MISMATCH", "Apply current PostgreSQL migrations before activating a MongoDB target.")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	if err != nil {
		return empty, 0, err
	}
	if !mongoStageMatches(stage, proof.MongoCutoverTarget) {
		return empty, 0, claimFault("TARGET_MISMATCH", "The connected PostgreSQL target does not match the MongoDB seal.")
	}
	if err := authenticateFrozenRuntimeOwner(ctx, tx, stage.Tenant, owner); err != nil {
		return empty, 0, err
	}
	return stage, status.Version, nil
}

func sameMongoSeal(a, b storage.MongoCutoverSeal) bool {
	return a.MongoCutoverTarget == b.MongoCutoverTarget && a.SealedEpoch == b.SealedEpoch && a.SealedAt.Equal(b.SealedAt)
}

func readMongoActivationSeal(stage storage.CutoverStage, encoded []byte) (storage.MongoCutoverSeal, error) {
	var seal storage.MongoCutoverSeal
	if stage.MongoSource == nil || stage.Activation == nil || json.Unmarshal(encoded, &seal) != nil || !seal.Valid() {
		return seal, errors.New("PostgreSQL MongoDB activation has an invalid source seal")
	}
	// Native restore assigns a different target ID without changing the historical proof.
	stage.TargetID = stage.Activation.TargetID
	if !mongoStageMatches(stage, seal.MongoCutoverTarget) || !seal.SealedAt.Equal(stage.Activation.SourceSealedAt) {
		return seal, errors.New("PostgreSQL MongoDB activation does not match its durable source seal")
	}
	return seal, nil
}
