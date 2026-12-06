// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// ActivateCutover grants write authority using a verified, immutable SQLite seal.
func (s *Schema) ActivateCutover(ctx context.Context, tenant, targetID, owner string,
	source storage.SnapshotCutover, proof storage.CutoverSeal) (storage.CutoverStage, error) {
	return s.activateCutoverOn(ctx, s.pool, tenant, targetID, owner, source, proof)
}

func (s *Schema) activateCutoverOn(ctx context.Context, writer transactionStarter, tenant, targetID, owner string,
	source storage.SnapshotCutover, proof storage.CutoverSeal) (storage.CutoverStage, error) {
	if !identifier.MatchString(tenant) || tenant != proof.Tenant || targetID == "" || targetID != proof.TargetID || proof.SealedAt.IsZero() {
		return storage.CutoverStage{}, errors.New("the configured PostgreSQL target does not match the SQLite source seal")
	}
	if len(owner) < 32 || len(owner) > 512 || strings.ContainsAny(owner, " \r\n\t") {
		return storage.CutoverStage{}, errors.New("activate requires a valid MANTIS_OWNER_TOKEN for the target")
	}
	readStage := func(tx pgx.Tx, version int) (storage.CutoverStage, error) {
		stage, err := readCutoverTarget(ctx, tx, version)
		if err != nil {
			return stage, err
		}
		if stage.Source == nil || *stage.Source != source || stage.TargetID != proof.TargetID || stage.Tenant != proof.Tenant ||
			stage.SourceSHA256 != proof.SourceSHA256 || len(stage.Deferred) != 0 {
			return stage, errors.New("the staged PostgreSQL target does not match the source seal, checksum or epoch")
		}
		return stage, nil
	}
	var out storage.CutoverStage
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		version, err := s.sqliteActivationVersion(ctx, tx)
		if err != nil {
			return err
		}
		// Use the same lock as staging, ahead of any fence DDL or bootstrap.
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		out, err = readStage(tx, version)
		if err != nil {
			return err
		}
		if out.Activation != nil {
			return checkCutoverActivationReplay(ctx, tx, out, proof, owner)
		}
		if err := s.verifySealableCutoverContent(ctx, tx, version, out); err != nil {
			return err
		}
		if err := removeCutoverTargetFences(ctx, tx); err != nil {
			return err
		}
		if err := bootstrapRuntimeOwner(ctx, tx, out.Tenant, owner); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage
			SET activated_target_id=target_id,source_sealed_at=$1,activated_at=clock_timestamp(),activated_by=session_user WHERE id=1`, proof.SealedAt); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	out, err = recoverTaskCommandReceipt(ctx, s.pool, source.CutoverID, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		version, err := s.sqliteActivationVersion(ctx, tx)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		stage, err := readStage(tx, version)
		if err != nil {
			return stage, err
		}
		if stage.Activation == nil {
			return stage, errUnknownTaskCommit
		}
		return stage, checkCutoverActivationReplay(ctx, tx, stage, proof, owner)
	})
	return out, cutoverDatabaseError(err)
}

func (s *Schema) sqliteActivationVersion(ctx context.Context, tx pgx.Tx) (int, error) {
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return 0, err
	}
	if status.Version < cutoverActivationVersion || status.Version != status.TargetVersion {
		return 0, errors.New("apply the current PostgreSQL migrations before activating the target")
	}
	return status.Version, nil
}

func checkCutoverActivationReplay(ctx context.Context, tx pgx.Tx, stage storage.CutoverStage, proof storage.CutoverSeal, owner string) error {
	if stage.Activation.TargetID != proof.TargetID || !stage.Activation.SourceSealedAt.Equal(proof.SealedAt) {
		return errors.New("the existing PostgreSQL activation receipt does not match the source seal")
	}
	digest, err := readRuntimeOwnerDigest(ctx, tx, stage.Tenant)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(digest), []byte(credentialDigest(owner))) != 1 {
		return claimFault("FORBIDDEN", "Configured Owner credential does not match the activated tenant.")
	}
	return nil
}

func removeCutoverTargetFences(ctx context.Context, tx pgx.Tx) error {
	names, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, err := tx.Exec(ctx, `DROP TRIGGER `+stagedWriteFence+` ON `+pgx.Identifier{"mantis", name}.Sanitize()); err != nil {
			return err
		}
	}
	return nil
}
