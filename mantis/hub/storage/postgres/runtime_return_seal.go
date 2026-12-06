// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"regexp"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var sqliteReturnID = regexp.MustCompile(`^sqlite-[a-f0-9]{32}$`)
var returnDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)

// SealReturn checks the frozen source again before making its writer fence permanent.
func (s *Schema) SealReturn(ctx context.Context, stage storage.ReturnStage, witness string,
	project func(storage.ReturnImage) (string, error)) (storage.CutoverStage, error) {
	return s.sealReturnOn(ctx, s.pool, stage, witness, project)
}

func (s *Schema) sealReturnOn(ctx context.Context, writer transactionStarter, stage storage.ReturnStage, witness string,
	project func(storage.ReturnImage) (string, error)) (storage.CutoverStage, error) {
	if stage.Phase != "return-staged" || len(stage.Deferred) != 0 || !sqliteReturnID.MatchString(stage.TargetID) ||
		!returnDigest.MatchString(stage.SourceSHA256) || !returnDigest.MatchString(stage.TargetSHA256) || !returnDigest.MatchString(witness) {
		return storage.CutoverStage{}, errors.New("the SQLite target must be fully staged and audited before sealing the PostgreSQL source")
	}
	checkDestination := func(seal *storage.ReturnSeal) error {
		if !seal.Matches(stage, witness) {
			return errors.New("the PostgreSQL return epoch is sealed for a different SQLite destination")
		}
		return nil
	}
	var out storage.CutoverStage
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		current, version, err := s.originalReturn(ctx, tx, stage.PostgresReturn)
		if err != nil {
			return err
		}
		if current.ReturnSeal != nil {
			if err := checkDestination(current.ReturnSeal); err != nil {
				return err
			}
			out = current
			return nil
		}
		if err := lockGraphUse(ctx, tx); err != nil {
			return err
		}
		if err := lockReturnBusinessWrites(ctx, tx, true); err != nil {
			return err
		}
		source := stage.PostgresReturn
		if err := s.readReturnImage(ctx, tx, source.Tenant, source.TargetID, source.CutoverID, source.Epoch, func(image storage.ReturnImage) error {
			actual, err := project(image)
			if err != nil {
				return err
			}
			if actual != stage.SourceSHA256 || len(image.Deferred) != 0 {
				return errors.New("the live PostgreSQL source does not match the staged SQLite projection")
			}
			return nil
		}); err != nil {
			return err
		}
		seal := storage.ReturnSeal{TargetID: stage.TargetID, SourceSHA256: stage.SourceSHA256, TargetSHA256: stage.TargetSHA256, WitnessSHA256: witness}
		if err := recordReturnSeal(ctx, tx, seal); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, version)
		return err
	})
	out, err = recoverTaskCommandReceipt(ctx, s.pool, stage.PostgresReturn.CutoverID, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		current, _, err := s.originalReturn(ctx, tx, stage.PostgresReturn)
		if err != nil {
			return current, err
		}
		if current.ReturnSeal == nil {
			return current, errUnknownTaskCommit
		}
		return current, checkDestination(current.ReturnSeal)
	})
	return out, cutoverDatabaseError(err)
}

func recordReturnSeal(ctx context.Context, tx pgx.Tx, seal storage.ReturnSeal) error {
	result, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET return_seal=jsonb_build_object(
		'target_id',$1::text,'source_sha256',$2::text,'target_sha256',$3::text,'witness_sha256',$4::text,
		'sealed_at', to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),'sealed_by',session_user)
		WHERE id=1 AND return_seal IS NULL`, seal.TargetID, seal.SourceSHA256, seal.TargetSHA256, seal.WitnessSHA256)
	if err == nil && result.RowsAffected() != 1 {
		return claimFault("CONFLICT", "The PostgreSQL return source changed before sealing.")
	}
	return err
}

// ReadReturnSeal trusts only the original PostgreSQL database, even if a
// native restore contains a byte-for-byte copy of the sealed receipt.
func (s *Schema) ReadReturnSeal(ctx context.Context, expected storage.CutoverReturn) (storage.ReturnSeal, error) {
	var seal storage.ReturnSeal
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		stage, _, err := s.originalReturn(ctx, tx, expected)
		if err != nil {
			return err
		}
		if stage.ReturnSeal == nil {
			return errors.New("the original PostgreSQL source must be sealed before SQLite activation")
		}
		seal = *stage.ReturnSeal
		return nil
	})
	return seal, cutoverDatabaseError(err)
}

func (s *Schema) originalReturn(ctx context.Context, tx pgx.Tx, expected storage.CutoverReturn) (storage.CutoverStage, int, error) {
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return storage.CutoverStage{}, 0, err
	}
	if status.Version < cutoverReturnSealVersion || status.Version != status.TargetVersion {
		return storage.CutoverStage{}, 0, errors.New("apply the current PostgreSQL migrations before sealing the return source")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	if err != nil {
		return stage, 0, err
	}
	if stage.Source == nil || stage.Activation == nil || stage.TargetID != expected.TargetID || stage.Activation.TargetID != expected.TargetID ||
		stage.PostgresReturn == nil || *stage.PostgresReturn != expected || expected.Phase != "frozen" {
		return stage, 0, errors.New("the return seal requires the original frozen PostgreSQL database, tenant and epoch")
	}
	return stage, status.Version, nil
}
