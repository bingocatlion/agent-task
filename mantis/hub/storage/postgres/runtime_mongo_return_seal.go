// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"regexp"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnTargetUUID = regexp.MustCompile(`^[0-9a-f]{32}$`)

// SealMongoReturn irrevocably binds the original frozen source to one audited destination.
func (s *Schema) SealMongoReturn(ctx context.Context, expected storage.CutoverReturn, owner, sourceDigest, targetID, targetDigest string,
	verify func(context.Context, storage.MongoReturnSource) (storage.MongoReturnReady, error)) (storage.CutoverStage, error) {
	return s.sealMongoReturnOn(ctx, s.pool, expected, owner, sourceDigest, targetID, targetDigest, verify)
}

func (s *Schema) sealMongoReturnOn(ctx context.Context, writer transactionStarter, expected storage.CutoverReturn,
	owner, sourceDigest, targetID, targetDigest string,
	verify func(context.Context, storage.MongoReturnSource) (storage.MongoReturnReady, error)) (storage.CutoverStage, error) {
	if !mongoReturnTargetUUID.MatchString(targetID) || !returnDigest.MatchString(sourceDigest) || !returnDigest.MatchString(targetDigest) {
		return storage.CutoverStage{}, claimFault("VALIDATION", "Supply the original MongoDB target ID and the verified source and target digests.")
	}
	wanted := newMongoReturnSeal(expected, sourceDigest, targetID, targetDigest)
	checkDestination := func(seal storage.ReturnSeal) error {
		if !sameMongoReturnSeal(seal, wanted) {
			return claimFault("SOURCE_SEALED", "The PostgreSQL source is already sealed for different MongoDB return coordinates.")
		}
		return nil
	}
	var result storage.CutoverStage
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		current, version, err := s.originalMongoReturn(ctx, tx, expected, owner)
		if err != nil {
			return err
		}
		if current.ReturnSeal != nil {
			result = current
			return checkDestination(*current.ReturnSeal)
		}
		if err := lockGraphUse(ctx, tx); err != nil {
			return err
		}
		if err := lockReturnBusinessWrites(ctx, tx, true); err != nil {
			return err
		}
		source, err := s.inspectMongoReturnSnapshot(ctx, tx, expected, owner, sourceDigest, nil)
		if err != nil {
			return err
		}
		if source.SourceSHA256 != sourceDigest {
			return claimFault("SOURCE_MISMATCH", "The frozen PostgreSQL return source differs from the expected digest.")
		}
		verified, err := verify(s.mongoReturnSnapshotContext(ctx, tx, expected, owner, source), source)
		if err != nil {
			return err
		}
		if err := matchMongoReturnSealReady(verified, source, targetID, targetDigest); err != nil {
			return err
		}
		if err := recordReturnSeal(ctx, tx, wanted); err != nil {
			return err
		}
		result, err = readCutoverTarget(ctx, tx, version)
		return err
	})
	result, err = recoverTaskCommandReceipt(ctx, s.pool, expected.CutoverID, result, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		current, _, err := s.originalMongoReturn(ctx, tx, expected, owner)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		if current.ReturnSeal == nil {
			return storage.CutoverStage{}, errUnknownTaskCommit
		}
		if err := checkDestination(*current.ReturnSeal); err != nil {
			return storage.CutoverStage{}, taskReceiptResultError{err}
		}
		return current, checkCutoverTarget(ctx, tx)
	})
	if err != nil {
		return storage.CutoverStage{}, cutoverDatabaseError(err)
	}
	return result, nil
}

// ReadMongoReturnSeal accepts a receipt only from the original live PostgreSQL database.
func (s *Schema) ReadMongoReturnSeal(ctx context.Context, expected storage.CutoverReturn, owner string) (storage.ReturnSeal, error) {
	var result storage.ReturnSeal
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		current, _, err := s.originalMongoReturn(ctx, tx, expected, owner)
		if err != nil {
			return err
		}
		if current.ReturnSeal == nil {
			return claimFault("SOURCE_NOT_SEALED", "The original PostgreSQL source has no committed MongoDB return seal.")
		}
		result = *current.ReturnSeal
		return nil
	})
	if err != nil {
		return storage.ReturnSeal{}, cutoverDatabaseError(err)
	}
	return result, nil
}

func (s *Schema) originalMongoReturn(ctx context.Context, tx pgx.Tx, expected storage.CutoverReturn,
	owner string) (storage.CutoverStage, int, error) {
	var empty storage.CutoverStage
	if !identifier.MatchString(expected.Tenant) || !identifier.MatchString(expected.TargetID) ||
		!identifier.MatchString(expected.CutoverID) || expected.Epoch < 3 {
		return empty, 0, claimFault("VALIDATION", "Supply the original PostgreSQL target, tenant, return ID and frozen epoch.")
	}
	if len(owner) < 16 {
		return empty, 0, claimFault("FORBIDDEN", "The original PostgreSQL tenant Owner is required for a MongoDB return seal.")
	}
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return empty, 0, err
	}
	if status.Version != status.TargetVersion || status.Version < mongoReturnSealVersion {
		return empty, 0, claimFault("SOURCE_MISMATCH", "Apply the current PostgreSQL migrations before using the MongoDB return seal.")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	if err != nil {
		return empty, 0, err
	}
	frozen := stage.PostgresReturn
	if stage.MongoSeal == nil || stage.Activation == nil || stage.TargetID != expected.TargetID ||
		stage.Activation.TargetID != expected.TargetID || frozen == nil || frozen.TargetID != expected.TargetID ||
		frozen.Tenant != expected.Tenant || frozen.CutoverID != expected.CutoverID || frozen.Epoch != expected.Epoch ||
		(stage.Phase != "return-frozen" && stage.Phase != "return-sealed") {
		return empty, 0, claimFault("SOURCE_MISMATCH", "The MongoDB return seal requires the original frozen PostgreSQL source and epoch.")
	}
	if err := authenticateFrozenRuntimeOwner(ctx, tx, expected.Tenant, owner); err != nil {
		return empty, 0, err
	}
	return stage, status.Version, nil
}

func newMongoReturnSeal(expected storage.CutoverReturn, sourceDigest, targetID, targetDigest string) storage.ReturnSeal {
	return storage.ReturnSeal{TargetID: "mongodb-" + targetID, SourceSHA256: sourceDigest,
		TargetSHA256: targetDigest, WitnessSHA256: storage.MongoReturnWitness(expected, sourceDigest, targetID, targetDigest)}
}

func sameMongoReturnSeal(saved, wanted storage.ReturnSeal) bool {
	wanted.SealedAt, wanted.SealedBy = saved.SealedAt, saved.SealedBy
	return saved == wanted
}

func matchMongoReturnSealReady(ready storage.MongoReturnReady, source storage.MongoReturnSource, targetID, targetDigest string) error {
	frozen := source.PostgresReturn
	reserved := ready.Reservation
	if ready.Format != storage.MongoReturnReadyFormat || ready.SchemaVersion < 29 || reserved.Phase != "reserved" ||
		reserved.TargetID != targetID || targetID == source.MongoSeal.Source.SourceID || reserved.ReservedAt.IsZero() ||
		reserved.PostgresTargetID != frozen.TargetID || reserved.Tenant != frozen.Tenant || reserved.ReturnID != frozen.CutoverID ||
		reserved.ReturnEpoch != frozen.Epoch || reserved.SourceSHA256 != source.SourceSHA256 || ready.TargetSHA256 != targetDigest {
		return claimFault("TARGET_MISMATCH", "The live MongoDB return target does not match the original reservation and approved readiness digest.")
	}
	return nil
}
