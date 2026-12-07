// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ApplyRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, token string, in storage.ApplyPlanBundleInput, compile storage.CompilePlanBundle) (storage.RuntimePlanPublication, error) {
	return s.applyRuntimePlanBundleOn(ctx, s.pool, key, token, in, compile)
}

func (s *Schema) applyRuntimePlanBundleOn(ctx context.Context, db transactionStarter, key storage.ProjectKey, token string,
	in storage.ApplyPlanBundleInput, compile storage.CompilePlanBundle,
) (storage.RuntimePlanPublication, error) {
	var out storage.RuntimePlanPublication
	err := s.runPlanCommandWithRecovery(ctx, db, key, token, in.ImportID, true, func(tx pgx.Tx, keys runtimePlanKeys, actor string, now time.Time, replayOnly bool) error {
		var sealed, saved []byte
		var fingerprint string
		var expected int64
		err := tx.QueryRow(ctx, `SELECT CASE WHEN NOT $5::boolean AND result IS NULL THEN payload END,fingerprint,expected_version,result
			FROM mantis.plan_previews WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`,
			key.Tenant, key.Project, in.Change, in.ImportID, replayOnly).
			Scan(&sealed, &fingerprint, &expected, &saved)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Plan preview not found in the selected project and change.")
		}
		if err != nil {
			return err
		}
		if fingerprint != in.ManifestSHA256 || expected != *in.ExpectedPlanVersion {
			return claimFault("CONFLICT", "Preview fingerprint or inspected plan version changed.")
		}
		if saved != nil {
			body, err := keys.open(saved, "preview-result", in.Change, in.ImportID)
			if err != nil {
				return err
			}
			return json.Unmarshal(body, &out)
		}
		if replayOnly {
			return errUnknownTaskCommit
		}
		version, err := runtimePlanVersion(ctx, tx, key, in.Change)
		if err != nil {
			return err
		}
		if version != expected {
			return claimFault("VERSION_CONFLICT", "The plan changed after preview. Generate another preview.")
		}
		bundle, err := openRuntimePlanBundle(keys, key, in.Change, in.ImportID, fingerprint, sealed)
		if err != nil {
			return err
		}
		out, err = publishRuntimePlanBundle(ctx, tx, key, keys, bundle, in.ImportID, version+1, actor, now, compile)
		return err
	})
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	return out, nil
}

func openRuntimePlanBundle(keys runtimePlanKeys, key storage.ProjectKey, change, id, fingerprint string, ciphertext []byte) (storage.PlanBundleInput, error) {
	var bundle storage.PlanBundleInput
	body, err := keys.open(ciphertext, "preview-source", change, id)
	if err != nil {
		return bundle, err
	}
	if credentialDigest(string(body)) != fingerprint {
		return bundle, errors.New("stored OpenSpec preview does not match its manifest")
	}
	if err := json.Unmarshal(body, &bundle); err != nil {
		return bundle, err
	}
	if bundle.Project != key.Project || bundle.Change != change {
		return bundle, errors.New("stored OpenSpec preview is outside the requested change")
	}
	return bundle, nil
}

func publishRuntimePlanBundle(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, bundle storage.PlanBundleInput,
	id string, version int64, actor string, now time.Time, compile storage.CompilePlanBundle,
) (storage.RuntimePlanPublication, error) {
	outline, files, diff, err := compile(bundle)
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	if err := inspectRuntimePlanPreview(ctx, tx, key, bundle.Change, diff); err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	tasks, err := importRuntimePlanInTx(ctx, tx, outline, actor, now)
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	out := storage.RuntimePlanPublication{ImportID: id, PlanVersion: version, Tasks: tasks, Documents: make([]storage.DocumentMeta, 0, len(files))}
	for _, file := range files {
		meta, err := publishRuntimePlanDocument(ctx, tx, keys, key, bundle.Change, actor, file, []byte(bundle.Files[file.Path]), now)
		if err != nil {
			return storage.RuntimePlanPublication{}, err
		}
		out.Documents = append(out.Documents, meta)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	saved, err := keys.seal(encoded, "preview-result", bundle.Change, id)
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	_, err = tx.Exec(ctx, `UPDATE mantis.plan_previews SET published_version=$5,result=$6,repository_id=$7,source_commit=$8
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`,
		key.Tenant, key.Project, bundle.Change, id, version, saved, bundle.RepositoryID, bundle.SourceCommit)
	return out, err
}

func (s *Schema) ListRuntimePlanImports(ctx context.Context, key storage.ProjectKey, token string, change string) ([]storage.PlanImportHistoryEntry, error) {
	var out []storage.PlanImportHistoryEntry
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, err := lockReviewActor(ctx, tx, key, token, true); err != nil {
			return err
		}
		var err error
		out, err = listRuntimePlanImports(ctx, tx, key, change, s)
		return err
	})
	return out, err
}

func listRuntimePlanImports(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, change string, schema *Schema) ([]storage.PlanImportHistoryEntry, error) {
	rows, err := tx.Query(ctx, `SELECT id,fingerprint,expected_version,COALESCE(published_version,0),COALESCE(repository_id,''),
		COALESCE(source_commit,''),created_at,repository_id IS NULL FROM mantis.plan_previews
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 ORDER BY created_at DESC,id DESC LIMIT 100`, key.Tenant, key.Project, change)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.PlanImportHistoryEntry{}
	var legacy []int
	for rows.Next() {
		var row storage.PlanImportHistoryEntry
		var missing bool
		if err := rows.Scan(&row.ImportID, &row.ManifestSHA256, &row.ExpectedPlanVersion, &row.PublishedVersion,
			&row.RepositoryID, &row.SourceCommit, &row.CreatedAt, &missing); err != nil {
			return nil, err
		}
		if missing {
			legacy = append(legacy, len(out))
		}
		row.CreatedAt = row.CreatedAt.UTC()
		out = append(out, row)
	}
	if err := rows.Err(); err != nil || len(legacy) == 0 {
		return out, err
	}
	keys, err := schema.runtimePlanKeys(ctx, tx, key, false)
	if err != nil {
		return nil, err
	}
	for _, index := range legacy {
		row := &out[index]
		var sealed []byte
		if err := tx.QueryRow(ctx, `SELECT payload FROM mantis.plan_previews WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`,
			key.Tenant, key.Project, change, row.ImportID).Scan(&sealed); err != nil {
			return nil, err
		}
		bundle, err := openRuntimePlanBundle(keys, key, change, row.ImportID, row.ManifestSHA256, sealed)
		if err != nil {
			return nil, err
		}
		row.RepositoryID, row.SourceCommit = bundle.RepositoryID, bundle.SourceCommit
	}
	return out, nil
}
