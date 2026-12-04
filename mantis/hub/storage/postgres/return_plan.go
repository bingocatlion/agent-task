// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type protectedReturnProjection struct {
	source string
	returnProjection
	convert func(returnContentKeys, pgx.Rows) ([]any, error)
}

var protectedReturnProjections = []protectedReturnProjection{
	{"plan_documents", returnProjection{"documents", "project change_key task_id name version media_type author created content_size content",
		`SELECT project_id,change_key,task_id,name,version,media_type,author,created_at,content_size,content_domain,content
		FROM mantis.plan_documents WHERE tenant_id=$1 ORDER BY project_id,change_key,task_id,name,version`}, returnDocument},
	{"plan_previews", returnProjection{"bundle_imports", "project change_key id expected_version fingerprint payload preview created repository_id source_commit published_version result payload_protected",
		`SELECT project_id,change_key,id,expected_version,fingerprint,payload,view,created_at,
		COALESCE(repository_id,''),COALESCE(source_commit,''),published_version,result
		FROM mantis.plan_previews WHERE tenant_id=$1 ORDER BY project_id,change_key,id`}, returnPreview},
	{"plan_stages", returnProjection{"bundle_stages", "project change_key id expected_version manifest preview_id",
		`SELECT project_id,change_key,id,expected_version,manifest,preview_id
		FROM mantis.plan_stages WHERE tenant_id=$1 ORDER BY project_id,change_key,id`}, returnPlanStage},
	{"plan_stage_files", returnProjection{"bundle_stage_files", "stage_id path content content_protected",
		`SELECT f.project_id,f.change_key,f.stage_id,f.path,f.content,s.manifest FROM mantis.plan_stage_files f
		JOIN mantis.plan_stages s ON (s.tenant_id,s.project_id,s.change_key,s.id)=(f.tenant_id,f.project_id,f.change_key,f.stage_id)
		WHERE f.tenant_id=$1 ORDER BY f.project_id,f.change_key,f.stage_id,f.path`}, returnStageFile},
	{"plan_import_conflicts", returnProjection{"bundle_import_conflicts", "project change_key id phase source_id code message message_ciphertext last_seen reviewed_at reviewed_by",
		`SELECT project_id,change_key,id,phase,source_id,code,message,message_ciphertext,last_seen,reviewed_at,reviewed_by
		FROM mantis.plan_import_conflicts WHERE tenant_id=$1 ORDER BY project_id,change_key,id`}, returnPlanConflict},
}

func returnPlanConflict(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var project, change, id, phase, source, code, message string
	var ciphertext []byte
	var seen time.Time
	var reviewed *time.Time
	var reviewer *string
	if err := row.Scan(&project, &change, &id, &phase, &source, &code, &message, &ciphertext, &seen, &reviewed, &reviewer); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	binding, err := storage.PlanConflictMessageBinding(change, id, phase, source, code)
	if err != nil {
		return nil, err
	}
	body := []byte(message)
	if ciphertext != nil {
		body, err = keys.open(project, ciphertext, storage.PlanConflictMessageDomain, change, id, phase, source, code)
		if err != nil {
			return nil, err
		}
	}
	protected := storage.ReturnContent{Project: project, Binding: binding, Body: body}
	var reviewTime any
	if reviewed != nil {
		reviewTime = *reviewed
	}
	return []any{project, change, id, phase, source, code, "", protected, seen, reviewTime, reviewer}, nil
}

type returnContentKeys struct {
	ledger cutoverTargetKeys
	keys   *storage.ContentKeyring
	scope  string
}

func (s *Schema) loadReturnContentKeys(ctx context.Context, tx pgx.Tx, tenant string) (returnContentKeys, error) {
	ledger, err := s.verifyCutoverContentKeys(ctx, tx, tenant)
	if err != nil {
		return returnContentKeys{}, err
	}
	keys := returnContentKeys{ledger: ledger, scope: "mantis-postgres-plan/v1:" + tenant}
	if len(ledger) != 0 {
		keys.keys, err = s.contentKeys()
	}
	return keys, err
}

func returnProtectedTables(tx pgx.Tx, tenant string, keys returnContentKeys, projections []protectedReturnProjection) []storage.CutoverTable {
	tables := make([]storage.CutoverTable, 0, len(projections))
	for _, projection := range projections {
		tables = append(tables, storage.CutoverTable{Name: projection.table, Relation: projection.table,
			Columns: strings.Fields(projection.columns), Open: func(ctx context.Context) (storage.CutoverRows, error) {
				rows, err := tx.Query(ctx, projection.query, tenant)
				if err != nil {
					return nil, cutoverDatabaseError(err)
				}
				return protectedReturnRows{returnRows{rows}, keys, projection.convert}, nil
			}})
	}
	return tables
}

type protectedReturnRows struct {
	returnRows
	keys    returnContentKeys
	convert func(returnContentKeys, pgx.Rows) ([]any, error)
}

func (r protectedReturnRows) Values() ([]any, error) { return r.convert(r.keys, r.Rows) }

func (k returnContentKeys) open(project string, ciphertext []byte, coordinates ...string) ([]byte, error) {
	if err := k.ledger.verifyHeader(project, ciphertext); err != nil {
		return nil, err
	}
	keys := runtimePlanKeys{keyring: k.keys, project: project, scope: k.scope}
	body, err := keys.open(ciphertext, coordinates...)
	if err != nil {
		return nil, errors.New("a frozen PostgreSQL content envelope failed authentication")
	}
	return body, nil
}

func returnDocument(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var doc runtimeDocument
	if err := row.Scan(&doc.Project, &doc.Change, &doc.TaskID, &doc.Name, &doc.Version, &doc.MediaType, &doc.Author,
		&doc.Created, &doc.Size, &doc.domain, &doc.ciphertext); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	binding, err := storage.SQLiteDocumentBinding(doc.DocumentRef)
	if err != nil {
		return nil, err
	}
	coordinates := []string{doc.domain, doc.Change, doc.TaskID, doc.Name, strconv.Itoa(doc.Version)}
	if doc.domain == "plan-document" {
		coordinates = []string{doc.domain, doc.Change, doc.Name, strconv.Itoa(doc.Version)}
	}
	body, err := keys.open(doc.Project, doc.ciphertext, coordinates...)
	if err != nil {
		return nil, err
	}
	if len(body) != doc.Size {
		clear(body)
		return nil, errors.New("a frozen PostgreSQL document does not match its recorded size")
	}
	content := storage.ReturnContent{Project: doc.Project, Binding: binding, Body: body}
	return []any{doc.Project, doc.Change, doc.TaskID, doc.Name, doc.Version, doc.MediaType, doc.Author, doc.Created, doc.Size, content}, nil
}

func returnPreview(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var project, change, id, fingerprint, repository, commit string
	var expected int64
	var published *int64
	var payload, view, result []byte
	var created time.Time
	if err := row.Scan(&project, &change, &id, &expected, &fingerprint, &payload, &view, &created, &repository, &commit, &published, &result); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	raw, err := keys.open(project, payload, "preview-source", change, id)
	if err != nil {
		return nil, err
	}
	var bundle storage.PlanBundleInput
	if credentialDigest(string(raw)) != fingerprint || json.Unmarshal(raw, &bundle) != nil ||
		bundle.Project != project || bundle.Change != change || bundle.RepositoryID != repository || bundle.SourceCommit != commit {
		clear(raw)
		return nil, errors.New("a frozen PostgreSQL plan candidate does not match its recorded coordinates")
	}
	binding, err := storage.SQLitePlanContentBinding("preview", id, change)
	if err != nil {
		clear(raw)
		return nil, err
	}
	preview, saved, err := returnPreviewReceipt(keys, project, change, id, fingerprint, expected, published, view, result)
	if err != nil {
		clear(raw)
		return nil, err
	}
	return []any{project, change, id, expected, fingerprint, storage.ReturnContent{Project: project, Binding: binding, Body: raw},
		preview, created, repository, commit, published, saved, 1}, nil
}

func returnPreviewReceipt(keys returnContentKeys, project, change, id, fingerprint string, expected int64, published *int64,
	view, result []byte) (string, any, error) {
	raw, err := keys.open(project, view, "preview-view", change, id)
	if err != nil {
		return "", nil, err
	}
	defer clear(raw)
	var preview storage.PlanImportPreview
	if json.Unmarshal(raw, &preview) != nil || preview.ImportID != id || preview.ManifestSHA256 != fingerprint || preview.ExpectedPlanVersion != expected {
		return "", nil, errors.New("a frozen PostgreSQL plan preview does not match its candidate")
	}
	if published == nil {
		return string(raw), nil, nil
	}
	body, err := keys.open(project, result, "preview-result", change, id)
	if err != nil {
		return "", nil, err
	}
	defer clear(body)
	var receipt storage.RuntimePlanPublication
	if json.Unmarshal(body, &receipt) != nil || receipt.ImportID != id || receipt.PlanVersion != *published {
		return "", nil, errors.New("a frozen PostgreSQL plan publication does not match its candidate")
	}
	return string(raw), receipt, nil
}

func openReturnPlanManifest(keys returnContentKeys, project, change, id string, ciphertext []byte) ([]byte, storage.PlanStageInput, error) {
	var stage storage.PlanStageInput
	body, err := keys.open(project, ciphertext, "manifest", change, id)
	if err != nil {
		return nil, stage, err
	}
	if json.Unmarshal(body, &stage) != nil || stage.Bundle.Project != project || stage.Bundle.Change != change {
		clear(body)
		return nil, stage, errors.New("a frozen PostgreSQL plan manifest does not match its stage")
	}
	return body, stage, nil
}

func returnPlanStage(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var project, change, id string
	var expected int64
	var preview *string
	var ciphertext []byte
	if err := row.Scan(&project, &change, &id, &expected, &ciphertext, &preview); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	body, _, err := openReturnPlanManifest(keys, project, change, id, ciphertext)
	if err != nil {
		return nil, err
	}
	defer clear(body)
	if id != "stage_"+credentialDigest(strconv.FormatInt(expected, 10)+"\n"+string(body)) {
		return nil, errors.New("a frozen PostgreSQL plan manifest does not match its recorded stage identifier")
	}
	return []any{project, change, id, expected, string(body), preview}, nil
}

func returnStageFile(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var project, change, id, path string
	var ciphertext, manifest []byte
	if err := row.Scan(&project, &change, &id, &path, &ciphertext, &manifest); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	metadata, stage, err := openReturnPlanManifest(keys, project, change, id, manifest)
	if err != nil {
		return nil, err
	}
	clear(metadata)
	proof, exists := stage.FileProofs[path]
	if !exists {
		return nil, errors.New("a frozen PostgreSQL plan file is absent from its manifest")
	}
	binding, err := storage.SQLitePlanContentBinding("stage", id, path)
	if err != nil {
		return nil, err
	}
	body, err := keys.open(project, ciphertext, "file", change, id, path)
	if err != nil {
		return nil, err
	}
	if len(body) != proof.Size || credentialDigest(string(body)) != proof.SHA256 {
		clear(body)
		return nil, errors.New("a frozen PostgreSQL plan file does not match its manifest")
	}
	return []any{id, path, storage.ReturnContent{Project: project, Binding: binding, Body: body}, 1}, nil
}
