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
	if !identifier.MatchString(tenant) || tenant != proof.Tenant || targetID == "" || targetID != proof.TargetID || proof.SealedAt.IsZero() {
		return storage.CutoverStage{}, errors.New("the configured PostgreSQL target does not match the SQLite source seal")
	}
	if len(owner) < 32 || len(owner) > 512 || strings.ContainsAny(owner, " \r\n\t") {
		return storage.CutoverStage{}, errors.New("activate requires a valid MANTIS_OWNER_TOKEN for the target")
	}
	var out storage.CutoverStage
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if status.Version < cutoverActivationVersion || status.Version != status.TargetVersion {
			return errors.New("apply the current PostgreSQL migrations before activating the target")
		}
		// Use the same lock as staging, ahead of any fence DDL or bootstrap.
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		if out.Source == nil || *out.Source != source || out.TargetID != proof.TargetID || out.Tenant != proof.Tenant || out.SourceSHA256 != proof.SourceSHA256 || len(out.Deferred) != 0 {
			return errors.New("the staged PostgreSQL target does not match the source seal, checksum or epoch")
		}
		if out.Activation != nil {
			return checkCutoverActivationReplay(ctx, tx, out, proof, owner)
		}
		if err := s.verifySealableCutoverContent(ctx, tx, status.Version, out); err != nil {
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
		out, err = readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	return out, cutoverDatabaseError(keyedCommandError(source.CutoverID, err))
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
