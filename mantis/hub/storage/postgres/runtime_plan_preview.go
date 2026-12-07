// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) PreviewRuntimePlanStage(ctx context.Context, key storage.ProjectKey, token string, ref storage.PlanStageRef, compile storage.CompilePlanBundle) (storage.PlanImportPreview, error) {
	return s.previewRuntimePlanStageOn(ctx, s.pool, key, token, ref, compile)
}

func (s *Schema) previewRuntimePlanStageOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token string,
	ref storage.PlanStageRef, compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	var out storage.PlanImportPreview
	err := s.runPlanCommandWithRecovery(ctx, database, key, token, ref.StageID, true, func(tx pgx.Tx, keys runtimePlanKeys, actor string, now time.Time, replayOnly bool) error {
		stage, err := getRuntimePlanStage(ctx, tx, key, keys, ref)
		if err != nil {
			return err
		}
		if stage.previewID != "" {
			var found bool
			out, found, err = getRuntimePlanPreview(ctx, tx, key, keys, ref.Change, stage.previewID)
			if err == nil && !found {
				return errors.New("linked PostgreSQL OpenSpec preview is missing")
			}
			return err
		}
		if replayOnly {
			return errUnknownTaskCommit
		}
		version, err := runtimePlanVersion(ctx, tx, key, ref.Change)
		if err != nil {
			return err
		}
		if version != stage.version {
			return claimFault("VERSION_CONFLICT", "The plan changed while files were staged. Start a new stage.")
		}
		stage.header.Bundle.Files, err = readRuntimeStagedFiles(ctx, tx, key, keys, ref, stage.header.FileProofs)
		if err != nil {
			return err
		}
		out, err = runtimePlanPreviewInTx(ctx, tx, keys, key, stage.header.Bundle, version, actor, now, compile)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.plan_stages SET preview_id=$5 WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`,
			key.Tenant, key.Project, ref.Change, ref.StageID, out.ImportID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM mantis.plan_stage_files WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND stage_id=$4`,
			key.Tenant, key.Project, ref.Change, ref.StageID)
		return err
	})
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	return out, nil
}

func (s *Schema) PreviewRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, token string, in storage.PlanBundleInput, compile storage.CompilePlanBundle) (storage.PlanImportPreview, error) {
	return s.previewRuntimePlanBundleOn(ctx, s.pool, key, token, in, compile)
}

func (s *Schema) previewRuntimePlanBundleOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token string,
	in storage.PlanBundleInput, compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	var out storage.PlanImportPreview
	if in.Project != key.Project {
		return out, claimFault("VALIDATION", "Supply the project for this OpenSpec preview.")
	}
	command := storage.InlinePlanPreviewCommand{Input: in}
	err := s.runPlanCommandWithRecovery(ctx, database, key, token, cmp.Or(in.RequestID, in.Change), in.RequestID != "", func(tx pgx.Tx, keys runtimePlanKeys, actor string, now time.Time, replayOnly bool) error {
		var err error
		out, err = command.Record(ctx, commandReceipts{tx, key.Tenant}, replayOnly, func(input storage.PlanBundleInput) (storage.PlanImportPreview, error) {
			version, err := runtimePlanVersion(ctx, tx, key, input.Change)
			if err != nil {
				return storage.PlanImportPreview{}, err
			}
			return runtimePlanPreviewInTx(ctx, tx, keys, key, input, version, actor, now, compile)
		}, func(id string) (storage.PlanImportPreview, error) {
			saved, found, err := getRuntimePlanPreview(ctx, tx, key, keys, in.Change, id)
			if err == nil && !found {
				err = pgx.ErrNoRows
			}
			return saved, err
		})
		return err
	})
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	return out, nil
}

func runtimePlanPreviewInTx(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, in storage.PlanBundleInput,
	version int64, actor string, now time.Time, compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	var out storage.PlanImportPreview
	payload, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	digest := credentialDigest(string(payload))
	id := "import_" + credentialDigest(strconv.FormatInt(version, 10)+"\n"+digest)
	var priorID string
	err = tx.QueryRow(ctx, `SELECT id FROM mantis.plan_previews WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3
		AND fingerprint=$4 AND (expected_version=$5 OR published_version=$5)
		ORDER BY published_version IS NULL,created_at DESC,id LIMIT 1`, key.Tenant, key.Project, in.Change, digest, version).Scan(&priorID)
	if err == nil {
		id = priorID
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	prior, found, err := getRuntimePlanPreview(ctx, tx, key, keys, in.Change, id)
	if err != nil || found {
		return prior, err
	}
	outline, files, diff, err := compile(in)
	if err != nil {
		return out, err
	}
	if err := inspectRuntimePlanPreview(ctx, tx, key, in.Change, diff); err != nil {
		return out, err
	}
	// Validate with the same transactional path used by single-file imports.
	// Rolling back the savepoint also restores every project cursor and task.
	check, err := tx.Begin(ctx)
	if err != nil {
		return out, err
	}
	_, importErr := importRuntimePlanInTx(ctx, check, outline, actor, now)
	if err := errors.Join(importErr, check.Rollback(ctx)); err != nil {
		return out, err
	}
	out = storage.PlanImportPreview{ImportID: id, ManifestSHA256: digest, ExpectedPlanVersion: version, Files: files, Tasks: diff}
	encoded, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	sealedView, err := keys.seal(encoded, "preview-view", in.Change, id)
	if err != nil {
		return out, err
	}
	sealedPayload, err := keys.seal(payload, "preview-source", in.Change, id)
	if err != nil {
		return out, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_previews(tenant_id,project_id,change_key,id,expected_version,fingerprint,payload,view,created_at,repository_id,source_commit)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, key.Tenant, key.Project, in.Change, id, version, digest, sealedPayload, sealedView, now, in.RepositoryID, in.SourceCommit)
	return out, err
}

func getRuntimePlanPreview(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, change, id string) (storage.PlanImportPreview, bool, error) {
	var ciphertext []byte
	err := tx.QueryRow(ctx, `SELECT view FROM mantis.plan_previews WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`,
		key.Tenant, key.Project, change, id).Scan(&ciphertext)
	var out storage.PlanImportPreview
	if errors.Is(err, pgx.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	body, err := keys.open(ciphertext, "preview-view", change, id)
	if err != nil {
		return out, false, err
	}
	err = json.Unmarshal(body, &out)
	return out, err == nil, err
}

func inspectRuntimePlanPreview(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, change string, diff []storage.ImportTaskDiff) error {
	positions := make(map[string]int, len(diff))
	for i, item := range diff {
		positions[item.Key] = i
	}
	rows, err := tx.Query(ctx, `SELECT spec_key FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND source='openspec'
		ORDER BY position,id`, key.Tenant, key.Project, change)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var specKey string
		if err := rows.Scan(&specKey); err != nil {
			return err
		}
		i, found := positions[specKey]
		if !found {
			return claimFault("CONFLICT", "The manifest omitted an existing task: "+specKey)
		}
		diff[i].Action = "retain"
	}
	return rows.Err()
}
