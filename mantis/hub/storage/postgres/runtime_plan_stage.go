// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimePlanStage struct {
	header    storage.PlanStageInput
	version   int64
	previewID string
}

func runtimePlanVersion(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, change string) (int64, error) {
	var version int64
	err := tx.QueryRow(ctx, `SELECT import_version FROM mantis.plans WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`,
		key.Tenant, key.Project, change).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return version, err
}

func (s *Schema) runPlanCommandWithRecovery(ctx context.Context, database transactionStarter, key storage.ProjectKey, token, requestID string,
	replayFirst bool, apply func(pgx.Tx, runtimePlanKeys, string, time.Time, bool) error,
) error {
	run := s.runOwnerPlanCommandWithRecovery
	if replayFirst {
		run = s.runOwnerPlanReceipt
	}
	return run(ctx, database, key, token, requestID, func(tx pgx.Tx, actor reviewActor, now time.Time, replayOnly bool) error {
		keys, err := s.runtimePlanKeys(ctx, tx, key, !replayOnly)
		if err != nil {
			return err
		}
		return apply(tx, keys, actor.id, now, replayOnly)
	})
}

// runOwnerPlanReceipt checks for an exact committed receipt before queueing for
// the writer lock. Its replay callback must return an error for missing evidence.
func (s *Schema) runOwnerPlanReceipt(ctx context.Context, database transactionStarter, key storage.ProjectKey, token, requestID string,
	apply func(pgx.Tx, reviewActor, time.Time, bool) error,
) error {
	if requestID != "" {
		err := s.readOwnerPlanReceipt(ctx, key, token, apply)
		if err == nil {
			return nil
		}
		if rejected := taskReceiptReadError(err); rejected != nil {
			return rejected
		}
	}
	return s.runOwnerPlanCommandWithRecovery(ctx, database, key, token, requestID, apply)
}

// Recheck Owner authority and read the original evidence after an uncertain
// commit or source freeze, without acquiring the project writer lock.
func (s *Schema) runOwnerPlanCommandWithRecovery(ctx context.Context, database transactionStarter, key storage.ProjectKey, token, requestID string,
	apply func(pgx.Tx, reviewActor, time.Time, bool) error,
) error {
	err := taskCommand(ctx, database, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, key, token, true)
		if err != nil {
			return err
		}
		return apply(tx, actor, now, false)
	})
	if requestID == "" || ctx.Err() != nil || (!errors.Is(err, errUnknownTaskCommit) && !returnIsFrozen(err)) {
		return keyedCommandError(requestID, err)
	}
	readErr := s.readOwnerPlanReceipt(ctx, key, token, apply)
	if readErr == nil {
		return nil
	}
	var public *storage.TaskClaimError
	if errors.As(readErr, &public) {
		switch public.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return public
		}
	}
	return keyedCommandError(requestID, err)
}

func (s *Schema) readOwnerPlanReceipt(ctx context.Context, key storage.ProjectKey, token string,
	apply func(pgx.Tx, reviewActor, time.Time, bool) error,
) error {
	return taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, expires, err := lockReviewAuthority(ctx, tx, key, token, true)
		if err != nil {
			return err
		}
		var now time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		return apply(tx, actor, now, true)
	})
}

func (s *Schema) StartRuntimePlanStage(ctx context.Context, key storage.ProjectKey, token string, in storage.PlanStageInput) (storage.PlanStage, error) {
	return s.startRuntimePlanStageOn(ctx, s.pool, key, token, in)
}

func (s *Schema) startRuntimePlanStageOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token string,
	in storage.PlanStageInput,
) (storage.PlanStage, error) {
	if in.RequestID != "" && in.Bundle.Project != key.Project {
		return storage.PlanStage{}, claimFault("VALIDATION", "Supply the project for this OpenSpec stage.")
	}
	var out storage.PlanStage
	err := s.runOwnerPlanReceipt(ctx, database, key, token, in.RequestID, func(tx pgx.Tx, owner reviewActor, now time.Time, replayOnly bool) error {
		var err error
		out, err = in.Record(ctx, commandReceipts{tx, key.Tenant}, replayOnly, func(input storage.PlanStageInput) (storage.PlanStage, error) {
			body, err := json.Marshal(input)
			if err != nil {
				return storage.PlanStage{}, err
			}
			keys, err := s.runtimePlanKeys(ctx, tx, key, true)
			if err != nil {
				return storage.PlanStage{}, err
			}
			version, err := runtimePlanVersion(ctx, tx, key, input.Bundle.Change)
			if err != nil {
				return storage.PlanStage{}, err
			}
			stage := storage.PlanStage{StageID: "stage_" + credentialDigest(strconv.FormatInt(version, 10)+"\n"+string(body))}
			ciphertext, err := keys.seal(body, "manifest", input.Bundle.Change, stage.StageID)
			if err != nil {
				return stage, err
			}
			inserted, err := tx.Exec(ctx, `INSERT INTO mantis.plan_stages(tenant_id,project_id,change_key,id,expected_version,manifest)
				VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, key.Tenant, key.Project, input.Bundle.Change, stage.StageID, version, ciphertext)
			if err == nil && inserted.RowsAffected() != 0 && in.RequestID != "" {
				_, err = appendTaskEvent(ctx, tx, key, "", owner.id, storage.PlanStageStartedEvent, "", now)
			}
			return stage, err
		})
		return err
	})
	if in.RequestID == "" {
		return out, keyedCommandError(out.StageID, err)
	}
	if err != nil {
		return storage.PlanStage{}, err
	}
	return out, nil
}

func getRuntimePlanStage(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, ref storage.PlanStageRef) (runtimePlanStage, error) {
	var out runtimePlanStage
	var ciphertext []byte
	err := tx.QueryRow(ctx, `SELECT expected_version,manifest,COALESCE(preview_id,'') FROM mantis.plan_stages
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`, key.Tenant, key.Project, ref.Change, ref.StageID).
		Scan(&out.version, &ciphertext, &out.previewID)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "OpenSpec stage not found in the requested change.")
	}
	if err != nil {
		return out, err
	}
	manifest, err := keys.open(ciphertext, "manifest", ref.Change, ref.StageID)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(manifest, &out.header)
	return out, err
}

func (s *Schema) PutRuntimePlanStageFile(ctx context.Context, key storage.ProjectKey, token string, ref storage.PlanStageRef, path string, body []byte, proof storage.PlanStageFileProof) error {
	return s.putRuntimePlanStageFileOn(ctx, s.pool, key, token, ref, path, body, proof)
}

func (s *Schema) putRuntimePlanStageFileOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token string,
	ref storage.PlanStageRef, path string, body []byte, proof storage.PlanStageFileProof,
) error {
	return s.runPlanCommandWithRecovery(ctx, database, key, token, ref.StageID, true, func(tx pgx.Tx, keys runtimePlanKeys, _ string, _ time.Time, replayOnly bool) error {
		stage, err := getRuntimePlanStage(ctx, tx, key, keys, ref)
		if err != nil {
			return err
		}
		expected, exists := stage.header.FileProofs[path]
		if !exists || expected != proof || len(body) != proof.Size || credentialDigest(string(body)) != proof.SHA256 {
			return claimFault("CONFLICT", "File content does not match the staged manifest.")
		}
		if stage.previewID != "" {
			return nil
		}
		if replayOnly {
			return confirmRuntimePlanStageFile(ctx, tx, key, keys, ref, path, body)
		}
		ciphertext, err := keys.seal(body, "file", ref.Change, ref.StageID, path)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_stage_files(tenant_id,project_id,change_key,stage_id,path,content)
			VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, key.Tenant, key.Project, ref.Change, ref.StageID, path, ciphertext)
		return err
	})
}

func confirmRuntimePlanStageFile(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, ref storage.PlanStageRef,
	path string, body []byte,
) error {
	var ciphertext []byte
	err := tx.QueryRow(ctx, `SELECT content FROM mantis.plan_stage_files
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND stage_id=$4 AND path=$5`,
		key.Tenant, key.Project, ref.Change, ref.StageID, path).Scan(&ciphertext)
	if err != nil {
		return err
	}
	saved, err := keys.open(ciphertext, "file", ref.Change, ref.StageID, path)
	if err != nil {
		return err
	}
	if !bytes.Equal(saved, body) {
		return errors.New("stored PostgreSQL upload does not match its manifest")
	}
	return nil
}

func readRuntimeStagedFiles(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, ref storage.PlanStageRef, expected map[string]storage.PlanStageFileProof) (map[string]string, error) {
	rows, err := tx.Query(ctx, `SELECT path,content FROM mantis.plan_stage_files
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND stage_id=$4`, key.Tenant, key.Project, ref.Change, ref.StageID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	files := make(map[string]string, len(expected))
	for rows.Next() {
		var path string
		var ciphertext []byte
		if err := rows.Scan(&path, &ciphertext); err != nil {
			return nil, err
		}
		body, err := keys.open(ciphertext, "file", ref.Change, ref.StageID, path)
		if err != nil {
			return nil, err
		}
		proof, exists := expected[path]
		if !exists || proof.Size != len(body) || proof.SHA256 != credentialDigest(string(body)) {
			return nil, claimFault("CONFLICT", "Stored OpenSpec file no longer matches its manifest.")
		}
		files[path] = string(body)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(files) != len(expected) {
		return nil, claimFault("CONFLICT", "Upload every declared OpenSpec file before requesting a preview.")
	}
	return files, nil
}
