// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var cutoverPlanTables = []struct {
	source string
	cutoverProjection
}{
	{"bundle_imports", cutoverProjection{"plan_previews",
		"project_id change_key id expected_version fingerprint payload view created_at repository_id source_commit published_version result",
		`SELECT project,change_key,id,expected_version,fingerprint,CAST(payload AS BLOB),CAST(preview AS BLOB),created,repository_id,
			source_commit,published_version,CAST(result AS BLOB),payload_protected FROM bundle_imports ORDER BY project,change_key,id`}},
	{"bundle_stages", cutoverProjection{"plan_stages", "project_id change_key id expected_version manifest preview_id",
		`SELECT project,change_key,id,expected_version,CAST(manifest AS BLOB),preview_id FROM bundle_stages ORDER BY project,change_key,id`}},
	{"bundle_stage_files", cutoverProjection{"plan_stage_files", "project_id change_key stage_id path content",
		`SELECT s.project,s.change_key,f.stage_id,f.path,f.content,CAST(s.manifest AS BLOB),f.content_protected
			FROM bundle_stage_files f JOIN bundle_stages s ON s.id=f.stage_id ORDER BY s.project,s.change_key,f.stage_id,f.path`}},
	{"bundle_import_conflicts", cutoverProjection{"plan_import_conflicts", "project_id change_key id phase source_id code message message_ciphertext last_seen reviewed_at reviewed_by",
		`SELECT project,change_key,id,phase,source_id,code,message,message_ciphertext,last_seen,reviewed_at,reviewed_by
			FROM bundle_import_conflicts ORDER BY project,change_key,id`}},
}

func projectCutoverPlans(ctx context.Context, db *sql.DB, tenant string, content cutoverContent, image *storage.CutoverImage, version int) error {
	var changed bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM plans WHERE import_version<>1)`).Scan(&changed); err != nil {
		return err
	}
	if changed {
		image.PlanTables = cutoverTables(db, tenant, []cutoverProjection{{"plan_import_versions", "project_id change_key import_version",
			`SELECT project,change_key,import_version FROM plans WHERE import_version<>1 ORDER BY project,change_key`}})
	}
	for _, relation := range cutoverPlanTables {
		if image.Deferred[relation.source] == 0 {
			continue
		}
		projection := relation.cutoverProjection
		if relation.source == "bundle_import_conflicts" && version < protectedPlanConflictsVersion {
			projection.query = strings.Replace(projection.query, "message_ciphertext", "NULL", 1)
		}
		table := cutoverTables(db, tenant, []cutoverProjection{projection})[0]
		if relation.source == "bundle_imports" || relation.source == "bundle_stage_files" || relation.source == "bundle_import_conflicts" {
			table.Open = func(ctx context.Context) (storage.CutoverRows, error) {
				return openCutoverPlanRows(ctx, db, tenant, content, projection)
			}
		}
		image.PlanTables = append(image.PlanTables, table)
		delete(image.Deferred, relation.source)
	}
	return nil
}

type cutoverPlanRows struct {
	cutoverRows
	keys      *storage.ContentKeyring
	namespace string
	table     string
}

func openCutoverPlanRows(ctx context.Context, db *sql.DB, tenant string, content cutoverContent, projection cutoverProjection) (storage.CutoverRows, error) {
	rows, err := db.QueryContext(ctx, projection.query)
	if err != nil {
		return nil, err
	}
	columns := strings.Fields(projection.columns)
	if projection.target == "plan_stage_files" {
		columns = append(columns, "source_manifest")
	}
	if projection.target != "plan_import_conflicts" {
		columns = append(columns, "source_protected")
	}
	return &cutoverPlanRows{cutoverRows: cutoverRows{Rows: rows, tenant: tenant, columns: columns},
		keys: content.keys, namespace: content.namespace, table: projection.target}, nil
}

func (r *cutoverPlanRows) Values() ([]any, error) {
	values, err := r.cutoverRows.Values()
	if err != nil {
		return nil, err
	}
	if r.table == "plan_import_conflicts" {
		return r.conflict(values)
	}
	if protected, ok := values[len(values)-1].(int64); !ok || protected != 1 {
		return nil, errors.New("protect legacy SQLite plan content before freezing the source")
	}
	if r.table == "plan_previews" {
		return r.preview(values[:len(values)-1])
	}
	return r.file(values[:len(values)-1])
}

func (r *cutoverPlanRows) conflict(values []any) ([]any, error) {
	project, change, id := values[1].(string), values[2].(string), values[3].(string)
	message, ok := values[7].(string)
	if !ok {
		return nil, errors.New("a frozen SQLite plan conflict has invalid message storage")
	}
	body := []byte(message)
	if values[8] != nil {
		ciphertext, ok := values[8].([]byte)
		if !ok || r.keys == nil {
			return nil, errors.New("a frozen SQLite plan conflict is missing its content protection")
		}
		binding, err := storage.PlanConflictMessageBinding(change, id, values[4].(string), values[5].(string), values[6].(string))
		if err != nil {
			return nil, err
		}
		body, err = r.keys.Open(r.namespace, project, binding, ciphertext)
		if err != nil {
			return nil, errors.New("a frozen SQLite plan conflict failed content authentication")
		}
	}
	values[7], values[8] = "", body
	return values, nil
}

func (r *cutoverPlanRows) open(project, kind, id, path string, ciphertext []byte) ([]byte, error) {
	binding, err := storage.SQLitePlanContentBinding(kind, id, path)
	if err != nil {
		return nil, err
	}
	body, err := r.keys.Open(r.namespace, project, binding, ciphertext)
	if err != nil {
		return nil, errors.New("a frozen SQLite plan record failed content authentication")
	}
	return body, nil
}

func (r *cutoverPlanRows) preview(values []any) ([]any, error) {
	project, change, id := values[1].(string), values[2].(string), values[3].(string)
	body, err := r.open(project, "preview", id, change, values[6].([]byte))
	if err != nil {
		return nil, err
	}
	var bundle storage.PlanBundleInput
	var preview storage.PlanImportPreview
	if cutoverGraphDigest(body) != values[5] || json.Unmarshal(body, &bundle) != nil || bundle.Project != project || bundle.Change != change ||
		json.Unmarshal(values[7].([]byte), &preview) != nil || preview.ImportID != id ||
		preview.ManifestSHA256 != values[5] || preview.ExpectedPlanVersion != values[4] {
		clear(body)
		return nil, errors.New("frozen plan candidate does not match its original coordinates")
	}
	values[6], values[9], values[10] = body, bundle.RepositoryID, bundle.SourceCommit
	if values[12] != nil {
		raw := values[12].([]byte)
		var original struct {
			ImportID    string `json:"import_id"`
			PlanVersion int64  `json:"plan_version"`
		}
		if json.Unmarshal(raw, &original) != nil || original.ImportID != id || original.PlanVersion != values[11] {
			clear(body)
			return nil, errors.New("frozen plan publication receipt does not match its original coordinates")
		}
		values[12], err = json.Marshal(storage.RuntimePlanPublication{ImportID: id, PlanVersion: original.PlanVersion, ImportedResponse: raw})
		if err != nil {
			clear(body)
			return nil, err
		}
	}
	return values, nil
}

func (r *cutoverPlanRows) file(values []any) ([]any, error) {
	project, change, id, path := values[1].(string), values[2].(string), values[3].(string), values[4].(string)
	body, err := r.open(project, "stage", id, path, values[5].([]byte))
	if err != nil {
		return nil, err
	}
	var manifest storage.PlanStageInput
	if json.Unmarshal(values[6].([]byte), &manifest) != nil || manifest.Bundle.Project != project || manifest.Bundle.Change != change {
		clear(body)
		return nil, errors.New("frozen plan stage manifest is invalid")
	}
	proof, declared := manifest.FileProofs[path]
	if !declared || proof.Size != len(body) || proof.SHA256 != cutoverGraphDigest(body) {
		clear(body)
		return nil, errors.New("frozen plan file does not match its manifest")
	}
	values[5] = body
	return values[:6], nil
}
