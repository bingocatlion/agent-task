// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (drafts mongoPlanArchive) cutoverTables(tenant string, keys *storage.ContentKeyring) storage.RuntimeArchivePlanDrafts {
	var out storage.RuntimeArchivePlanDrafts
	if len(drafts.previews)+len(drafts.stages) == 0 {
		return out
	}
	source := Store{contentKeys: keys}
	fileParts := make(map[planResourceID][]planBundlePart)
	for id, part := range drafts.parts {
		if id.Kind == planPartPreviewFile || id.Kind == planPartStageFile {
			fileParts[id.Resource] = append(fileParts[id.Resource], part)
		}
	}
	out.Counts = make(map[string]int64)
	out.SourceKeys = int64(len(drafts.keys))
	out.SourceParts = int64(len(drafts.parts))
	addTable := func(name, columns string, rows []func() ([]any, error)) {
		if len(rows) == 0 {
			return
		}
		out.Counts[name] = int64(len(rows))
		out.Tables = append(out.Tables, storage.CutoverTable{Name: name, Relation: name, Columns: strings.Fields(columns),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				if keys == nil {
					return nil, errors.New("OpenSpec archive requires the source content keyring")
				}
				return &archiveProjectionRows{ctx: ctx, rows: rows}, nil
			}})
	}
	previews := make([]func() ([]any, error), 0, len(drafts.previews))
	for _, id := range sortedArchivePlanIDs(drafts.previews) {
		row := drafts.previews[id]
		previews = append(previews, func() ([]any, error) {
			return drafts.previewValues(tenant, &source, row, fileParts[id])
		})
	}
	addTable("plan_previews", "tenant_id project_id change_key id expected_version fingerprint payload view created_at repository_id source_commit published_version result", previews)
	var stages, files []func() ([]any, error)
	for _, id := range sortedArchivePlanIDs(drafts.stages) {
		stage := drafts.stages[id]
		stages = append(stages, func() ([]any, error) {
			return drafts.stageValues(tenant, &source, stage, fileParts[id])
		})
		for _, part := range fileParts[id] {
			files = append(files, func() ([]any, error) {
				body, err := source.openPlanBytes(id, planPartStageFile, part.Path, part.Content)
				if err != nil {
					return nil, err
				}
				return []any{tenant, id.Plan.Scope.Project, id.Plan.Change, id.Reference, part.Path, body}, nil
			})
		}
	}
	addTable("plan_stages", "tenant_id project_id change_key id expected_version manifest preview_id", stages)
	addTable("plan_stage_files", "tenant_id project_id change_key stage_id path content", files)
	return out
}

func (drafts mongoPlanArchive) previewValues(tenant string, source *Store, row planPreviewDocument, parts []planBundlePart) ([]any, error) {
	id := row.ID
	manifest, err := source.openPlanBytes(id, "preview-manifest", "", row.Manifest)
	if err != nil {
		return nil, err
	}
	defer clear(manifest)
	header, err := decodeArchivePlanManifest(id, manifest)
	if err != nil {
		return nil, err
	}
	if header.Bundle.RepositoryID != row.RepositoryID || header.Bundle.SourceCommit != row.SourceCommit {
		return nil, errors.New("MongoDB archive OpenSpec preview manifest has different source coordinates")
	}
	header.Bundle.Files, err = archivePlanFiles(source, id, parts, header.FileProofs)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(header.Bundle)
	if err != nil {
		return nil, err
	}
	if len(header.Bundle.Files) != len(header.FileProofs) || bytesDigest(payload) != row.Digest {
		clear(payload)
		return nil, errors.New("MongoDB archive OpenSpec preview source does not match its fingerprint")
	}
	view, result, err := drafts.previewBodies(source, row)
	if err != nil {
		clear(payload)
		return nil, err
	}
	var published, saved any
	if row.PublishedVersion > 0 {
		published, saved = row.PublishedVersion, result
	}
	return []any{tenant, id.Plan.Scope.Project, id.Plan.Change, id.Reference, row.ExpectedVersion, row.Digest,
		payload, view, row.Created.UTC(), row.RepositoryID, row.SourceCommit, published, saved}, nil
}

func (drafts mongoPlanArchive) previewBodies(source *Store, row planPreviewDocument) ([]byte, []byte, error) {
	view, err := drafts.openPlanPreviewParts(source, row.ID, planPartPreviewView, row.ViewSize, row.ViewDigest)
	if err != nil {
		return nil, nil, err
	}
	if _, err := decodePlanPreviewView(row, view); err != nil {
		clear(view)
		return nil, nil, err
	}
	if row.PublishedVersion == 0 {
		return view, nil, nil
	}
	result, err := drafts.openPlanPreviewParts(source, row.ID, planPartPreviewResult, row.ResultSize, row.ResultDigest)
	if err == nil {
		_, err = decodePlanPublication(row, result)
	}
	if err != nil {
		clear(view)
		clear(result)
		return nil, nil, err
	}
	return view, result, nil
}

func (drafts mongoPlanArchive) openPlanPreviewParts(source *Store, id planResourceID, kind string, size int, digest string) ([]byte, error) {
	var body []byte
	for i := range planPartCount(size) {
		part := planPartNumber(i)
		row := drafts.parts[planBundlePartID{Resource: id, Kind: kind, Part: part}]
		raw, err := source.openPlanBytes(id, kind, part, row.Content)
		if err != nil || len(raw) != min(size-len(body), planPreviewPartSize) {
			clear(raw)
			clear(body)
			return nil, errors.New("MongoDB archive OpenSpec preview part failed authentication or size validation")
		}
		body = append(body, raw...)
		clear(raw)
	}
	if len(body) != size || bytesDigest(body) != digest {
		clear(body)
		return nil, errors.New("MongoDB archive OpenSpec preview parts do not match their digest")
	}
	return body, nil
}

func (drafts mongoPlanArchive) stageValues(tenant string, source *Store, stage planStageDocument, parts []planBundlePart) ([]any, error) {
	id := stage.ID
	manifest, err := source.openPlanBytes(id, "manifest", "", stage.Manifest)
	if err != nil {
		return nil, err
	}
	if err := drafts.verifyStageManifest(source, stage, manifest, parts); err != nil {
		clear(manifest)
		return nil, err
	}
	var preview any
	if stage.PreviewID != "" {
		preview = stage.PreviewID
	}
	return []any{tenant, id.Plan.Scope.Project, id.Plan.Change, id.Reference, stage.ExpectedVersion, manifest, preview}, nil
}

func (drafts mongoPlanArchive) verifyStageManifest(source *Store, stage planStageDocument, manifest []byte, parts []planBundlePart) error {
	id := stage.ID
	header, err := decodeArchivePlanManifest(id, manifest)
	if err != nil {
		return err
	}
	expected := "stage_" + digestCredential(strconv.FormatInt(stage.ExpectedVersion, 10)+"\n"+string(manifest))
	if id.Reference != expected {
		return errors.New("MongoDB archive OpenSpec stage ID differs from its manifest")
	}
	if stage.PreviewID == "" {
		_, err = archivePlanFiles(source, id, parts, header.FileProofs)
		return err
	}
	preview := drafts.previews[planResourceID{Plan: id.Plan, Reference: stage.PreviewID}]
	priorManifest, err := source.openPlanBytes(preview.ID, "preview-manifest", "", preview.Manifest)
	if err != nil {
		return err
	}
	defer clear(priorManifest)
	linked, err := decodeArchivePlanManifest(preview.ID, priorManifest)
	if err != nil {
		return err
	}
	header.Bundle.Files, linked.Bundle.Files = nil, nil
	if !reflect.DeepEqual(header, linked) {
		return errors.New("MongoDB archive OpenSpec stage manifest differs from its completed preview")
	}
	return nil
}

func decodeArchivePlanManifest(id planResourceID, raw []byte) (storage.PlanStageInput, error) {
	var header storage.PlanStageInput
	if len(raw) > maxPlanManifestBytes {
		return header, errors.New("MongoDB archive OpenSpec manifest exceeds the supported size")
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return header, err
	}
	if header.Bundle.Project != id.Plan.Scope.Project || header.Bundle.Change != id.Plan.Change {
		return header, errors.New("MongoDB archive OpenSpec manifest has invalid project or change")
	}
	return header, storage.ValidatePlanStage(header)
}

func archivePlanFiles(source *Store, id planResourceID, parts []planBundlePart, proofs map[string]storage.PlanStageFileProof) (map[string]string, error) {
	files := make(map[string]string, len(parts))
	for _, part := range parts {
		proof, found := proofs[part.Path]
		_, duplicate := files[part.Path]
		if !found || duplicate {
			return nil, errors.New("MongoDB archive OpenSpec contains a file outside its manifest")
		}
		raw, err := source.openPlanBytes(id, part.ID.Kind, part.Path, part.Content)
		if err != nil || !matchesPlanFileProof(raw, proof) {
			clear(raw)
			return nil, errors.New("MongoDB archive OpenSpec file failed authentication or manifest validation")
		}
		files[part.Path] = string(raw)
		clear(raw)
	}
	return files, nil
}

func sortedArchivePlanIDs[T any](values map[planResourceID]T) []planResourceID {
	return slices.SortedFunc(maps.Keys(values), compareArchivePlanID)
}
