// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"math"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

const returnFrozenMessage = "PostgreSQL source is frozen for return cutover"

func returnIsFrozen(err error) bool {
	var command *storage.TaskClaimError
	return errors.As(err, &command) && command.Code == "STORAGE_FROZEN" && command.Message == returnFrozenMessage
}

// ChangeReturnCutover changes the write authority of the original activated database.
func (s *Schema) ChangeReturnCutover(ctx context.Context, tenant, targetID, id string, epoch int64, freeze bool) (storage.CutoverStage, error) {
	return s.changeReturnCutoverOn(ctx, s.pool, tenant, targetID, id, epoch, freeze, false, "")
}

// ChangeMongoReturnCutover freezes or resumes the original MongoDB-derived
// PostgreSQL writer. It does not grant a MongoDB destination write authority.
func (s *Schema) ChangeMongoReturnCutover(ctx context.Context, tenant, targetID, id string, epoch int64, freeze bool, owner string) (storage.CutoverStage, error) {
	if len(owner) < 16 {
		return storage.CutoverStage{}, claimFault("FORBIDDEN", "The PostgreSQL tenant Owner is required to change the MongoDB return source.")
	}
	return s.changeReturnCutoverOn(ctx, s.pool, tenant, targetID, id, epoch, freeze, true, owner)
}

func (s *Schema) changeReturnCutoverOn(ctx context.Context, writer transactionStarter, tenant, targetID, id string, epoch int64, freeze, mongoReturn bool, owner string) (storage.CutoverStage, error) {
	if !identifier.MatchString(tenant) || !identifier.MatchString(id) || targetID == "" || epoch < 2 || epoch == math.MaxInt64 ||
		(freeze && epoch == math.MaxInt64-1) {
		return storage.CutoverStage{}, errors.New("supply the PostgreSQL tenant, target ID, return cutover ID and current epoch")
	}
	phase := "frozen"
	if !freeze {
		phase = "aborted"
	}
	matchesTransition := func(receipt *storage.CutoverReturn) bool {
		return receipt != nil && receipt.Phase == phase && receipt.CutoverID == id && receipt.Epoch == epoch+1
	}
	readSource := func(tx pgx.Tx) (storage.CutoverStage, int, error) {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return storage.CutoverStage{}, 0, err
		}
		if status.Version < cutoverReturnVersion || status.Version != status.TargetVersion {
			return storage.CutoverStage{}, 0, errors.New("apply the current PostgreSQL migrations before changing the return cutover")
		}
		stage, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return stage, 0, err
		}
		if stage.Activation == nil || stage.Tenant != tenant || stage.TargetID != targetID || stage.Activation.TargetID != targetID {
			return stage, 0, errors.New("return cutover requires the original activated PostgreSQL target")
		}
		if stage.ReturnSeal != nil {
			return stage, 0, errors.New("the PostgreSQL return source epoch is sealed and cannot change write authority")
		}
		if mongoReturn && (status.Version < mongoReturnFreezeVersion || stage.MongoSeal == nil) {
			return stage, 0, errors.New("the MongoDB return protocol requires an activated MongoDB source seal and the current schema")
		}
		if !mongoReturn && stage.Source == nil {
			return stage, 0, errors.New("the SQLite return protocol requires a target staged from SQLite")
		}
		return stage, status.Version, nil
	}
	var out storage.CutoverStage
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		stage, version, err := readSource(tx)
		if err != nil {
			return err
		}
		var currentEpoch int64
		if mongoReturn {
			currentEpoch = stage.MongoSeal.SealedEpoch
		} else {
			currentEpoch = stage.Source.Epoch
		}
		if last := stage.PostgresReturn; last != nil {
			if matchesTransition(last) {
				if mongoReturn {
					if err := authenticateFrozenRuntimeOwner(ctx, tx, tenant, owner); err != nil {
						return err
					}
				}
				out = stage
				return nil
			}
			currentEpoch = last.Epoch
		}
		if currentEpoch != epoch || (stage.Phase == "return-frozen") == freeze ||
			(!freeze && (stage.PostgresReturn == nil || stage.PostgresReturn.CutoverID != id)) {
			return errors.New("the return cutover phase, id or epoch does not match")
		}
		if err := lockGraphCleanup(ctx, tx); err != nil {
			return err
		}
		if err := lockReturnBusinessWrites(ctx, tx, freeze); err != nil {
			return err
		}
		if mongoReturn {
			if err := authenticateFrozenRuntimeOwner(ctx, tx, tenant, owner); err != nil {
				return err
			}
		}
		if freeze {
			if err := requireTaskQuestionReturnSupport(ctx, tx, version); err != nil {
				return err
			}
			if err := requireTaskLinkReturnSupport(ctx, tx, version); err != nil {
				return err
			}
			if err := requireTaskHierarchyReturnSupport(ctx, tx, version); err != nil {
				return err
			}
			if err := requireManagedConsoleReturnSupport(ctx, tx, version); err != nil {
				return err
			}
			if err := requireDrainedReturnCutover(ctx, tx); err != nil {
				return err
			}
			if err := installCutoverTargetFences(ctx, tx); err != nil {
				return err
			}
		} else if err := removeCutoverTargetFences(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET return_source_id=target_id,
			return_id=$1, return_epoch=$2, return_phase=$3, return_changed_at=clock_timestamp(), return_actor=session_user WHERE id=1`,
			id, epoch+1, phase); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	out, err = recoverTaskCommandReceipt(ctx, s.pool, id, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		current, _, err := readSource(tx)
		if err != nil {
			return current, err
		}
		if !matchesTransition(current.PostgresReturn) {
			return current, errUnknownTaskCommit
		}
		if mongoReturn {
			return current, authenticateFrozenRuntimeOwner(ctx, tx, tenant, owner)
		}
		return current, nil
	})
	return out, cutoverDatabaseError(err)
}

func lockReturnBusinessWrites(ctx context.Context, tx pgx.Tx, freeze bool) error {
	names, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return err
	}
	for i, table := range names {
		names[i] = pgx.Identifier{"mantis", table}.Sanitize()
	}
	mode := "SHARE ROW EXCLUSIVE"
	if !freeze {
		mode = "ACCESS EXCLUSIVE"
	}
	_, err = tx.Exec(ctx, `LOCK TABLE `+strings.Join(names, ",")+` IN `+mode+` MODE NOWAIT`)
	var conflict *pgconn.PgError
	if errors.As(err, &conflict) && conflict.Code == "55P03" {
		return claimFault("CONFLICT", "PostgreSQL business tables are busy. Retry when in-flight writes finish.")
	}
	return err
}

func requireDrainedReturnCutover(ctx context.Context, tx pgx.Tx) error {
	var oneTenant, unsettled bool
	err := tx.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM mantis.tenants),
		EXISTS(SELECT 1 FROM mantis.tasks WHERE status='doing')
		OR EXISTS(SELECT 1 FROM mantis.runner_dispatches WHERE status IN ('submitting','unresolved','running') OR release_pending)
		OR EXISTS(SELECT 1 FROM mantis.runner_dispatch_outbox)
		OR EXISTS(SELECT 1 FROM mantis.task_dispatch_occupancy)`).Scan(&oneTenant, &unsettled)
	if err != nil {
		return err
	}
	if !oneTenant {
		return errors.New("the PostgreSQL return cutover requires a dedicated single-tenant database")
	}
	if unsettled {
		return errors.New("drain live task leases and unsettled Runner dispatches before freezing PostgreSQL")
	}
	return requireCompletedKnowledgeRetention(ctx, tx)
}

func requireReturnWritable(ctx context.Context, db catalog) error {
	var frozen bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.cutover_target_stage s WHERE to_jsonb(s)->>'return_phase'='frozen')`).Scan(&frozen)
	if err == nil && frozen {
		return claimFault("STORAGE_FROZEN", returnFrozenMessage)
	}
	return err
}
