// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func archivePlanFamily(family string) bool {
	switch family {
	case "plan-stage", "plan-stage-file", "plan-preview", "plan-preview-head", "plan-preview-data", "plan-conflict", "plan-conflict-pending":
		return true
	default:
		return storage.IsPlanControlReceipt(family)
	}
}

type archivedPlanScope struct{ project, change string }

type archivedPlanData struct {
	tenant  string
	keys    *storage.ContentKeyring
	records map[string][]byte
	seen    map[string]bool
	project map[string]*archiveProject
}

// projectArchivePlans authenticates every draft, pending conflict and receipt before staging.
func projectArchivePlans(ctx context.Context, out *storage.RuntimeArchive, keys *storage.ContentKeyring,
	projects map[string]*archiveProject, records map[string][]byte,
) error {
	if len(records) == 0 {
		return nil
	}
	archive := archivedPlanData{tenant: out.Tenant, keys: keys, records: records, seen: make(map[string]bool), project: projects}
	var previews, stages, files, conflicts []archivedMemoryRow
	var indexes []string
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		fields := strings.Split(key, "/")
		family := fields[0]
		switch family {
		case "plan-preview-head", "plan-conflict-pending":
			indexes = append(indexes, key)
		case "plan-preview-data", "plan-stage-file":
			// Their parent records enumerate the complete set of permitted parts.
		case storage.PlanStageStartKind, storage.PlanConflictReviewKind, storage.PlanInlinePreviewKind:
			entry, err := archive.receipt(fields)
			if err != nil {
				return err
			}
			out.PlanControlReceipts = append(out.PlanControlReceipts, entry)
			archive.seen[key] = true
		case "plan-preview", "plan-stage", "plan-conflict":
			if !archive.validScope(fields, 4) || !storage.ValidRuntimeIdentifier(fields[3]) {
				return ErrNodeIntegrity
			}
			scope, id := archivedPlanScope{fields[1], fields[2]}, fields[3]
			switch family {
			case "plan-preview":
				preview, err := archive.previewRows(scope, id)
				if err != nil {
					return err
				}
				previews = append(previews, preview)
			case "plan-stage":
				stage, uploads, err := archive.stageRows(scope, id)
				if err != nil {
					return err
				}
				stages, files = append(stages, stage), append(files, uploads...)
			case "plan-conflict":
				conflict, err := archive.conflictRow(scope, id)
				if err != nil {
					return err
				}
				conflicts = append(conflicts, conflict)
				archive.seen[key] = true
			}
		default:
			return ErrNodeIntegrity
		}
	}
	for _, key := range indexes {
		if err := archive.validateIndex(strings.Split(key, "/")); err != nil {
			return err
		}
		archive.seen[key] = true
	}
	if len(archive.seen) != len(records) {
		return ErrNodeIntegrity
	}
	out.PlanDrafts.Counts = make(map[string]int64)
	for _, spec := range []struct {
		name, columns string
		rows          []archivedMemoryRow
	}{
		{"plan_previews", "tenant_id project_id change_key id expected_version fingerprint payload view created_at repository_id source_commit published_version result", previews},
		{"plan_stages", "tenant_id project_id change_key id expected_version manifest preview_id", stages},
		{"plan_stage_files", "tenant_id project_id change_key stage_id path content", files},
	} {
		if len(spec.rows) > 0 {
			out.PlanDrafts.Counts[spec.name] = int64(len(spec.rows))
			out.PlanDrafts.Tables = append(out.PlanDrafts.Tables, scyllaKnowledgeTable(spec.name, spec.columns, spec.rows))
		}
	}
	if len(conflicts) > 0 {
		out.PlanConflicts.Rows = int64(len(conflicts))
		out.PlanConflicts.Table = scyllaKnowledgeTable("plan_import_conflicts",
			"tenant_id project_id change_key id phase source_id code message message_ciphertext last_seen reviewed_at reviewed_by", conflicts)
	}
	return nil
}

func (a archivedPlanData) validScope(fields []string, n int) bool {
	return len(fields) == n && a.project[fields[1]] != nil && storage.ValidRuntimeIdentifier(fields[2])
}

func (a archivedPlanData) receipt(fields []string) (storage.RuntimeArchiveReceipt, error) {
	var out storage.RuntimeArchiveReceipt
	if !a.validScope(fields, 3) {
		return out, ErrNodeIntegrity
	}
	key := storage.CommandKey{Project: fields[1], Principal: "@owner", Kind: fields[0], RequestID: fields[2]}
	receipt, err := decodeArchiveValue[storage.Receipt](a.records[credentialReceiptKey(key)])
	if err != nil {
		return out, err
	}
	ack, err := storage.DecodePlanControlReceipt(key, receipt)
	if err != nil {
		return out, err
	}
	var ref string
	switch key.Kind {
	case storage.PlanStageStartKind:
		ref = planStageKey(storage.PlanStageRef{Project: key.Project, Change: ack.Change, StageID: ack.ID})
	case storage.PlanInlinePreviewKind:
		ref = planPreviewKey(key.Project, ack.Change, ack.ID)
		preview, err := decodeArchiveValue[runtimePlanPreview](a.records[ref])
		if err != nil || preview.History.ManifestSHA256 != receipt.Fingerprint {
			return out, ErrNodeIntegrity
		}
	case storage.PlanConflictReviewKind:
		ref = planConflictKey(key.Project, ack.Change, ack.ID)
	}
	if _, found := a.records[ref]; !found {
		return out, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt}, nil
}

func (a archivedPlanData) archivePart(key string, mark bool) ([]byte, bool, error) {
	data, found := a.records[key]
	if !found {
		return nil, false, nil
	}
	sealed, err := decodeArchiveValue[[]byte](data)
	if err == nil && mark {
		a.seen[key] = true
	}
	return sealed, true, err
}

func (a archivedPlanData) previewRows(scope archivedPlanScope, id string) (archivedMemoryRow, error) {
	row, err := decodeArchiveValue[runtimePlanPreview](a.records[planPreviewKey(scope.project, scope.change, id)])
	history := row.History
	project := a.project[scope.project]
	current := project.plans[scope.change].version()
	if err != nil || !validPlanPreviewRecord(row, id) || history.PublishedVersion > current || history.ExpectedPlanVersion > current ||
		!storage.ValidPlanGitRevision(history.SourceCommit) {
		return nil, ErrNodeIntegrity
	}
	if history.RepositoryID != "" {
		if _, found := project.repositories[history.RepositoryID]; !found {
			return nil, ErrNodeIntegrity
		}
	}
	values := func(mark bool) ([]any, error) {
		return a.previewValues(scope, row, mark)
	}
	if data, err := values(true); err != nil {
		return nil, err
	} else {
		for _, i := range []int{6, 7, 12} {
			if raw, ok := data[i].([]byte); ok {
				clear(raw)
			}
		}
	}
	return func() ([]any, error) { return values(false) }, nil
}

func (a archivedPlanData) previewValues(scope archivedPlanScope, row runtimePlanPreview, mark bool) ([]any, error) {
	history := row.History
	read := func(part string, spec planEncryptedParts) ([]byte, error) {
		base := planPreviewPayloadKey(scope.project, scope.change, history.ImportID, part)
		return openPlanParts(a.keys, a.tenant, scope.project, base, spec, func(key string) ([]byte, bool, error) { return a.archivePart(key, mark) })
	}
	source, err := read("source", row.Source)
	if err != nil {
		return nil, err
	}
	var bundle storage.PlanBundleInput
	if json.Unmarshal(source, &bundle) != nil || bundle.Project != scope.project || bundle.Change != scope.change ||
		bundle.RepositoryID != history.RepositoryID || bundle.SourceCommit != history.SourceCommit {
		return nil, ErrNodeIntegrity
	}
	view, err := read("view", row.View)
	if err != nil {
		return nil, err
	}
	var preview storage.PlanImportPreview
	if json.Unmarshal(view, &preview) != nil || preview.ImportID != history.ImportID || preview.ManifestSHA256 != history.ManifestSHA256 ||
		preview.ExpectedPlanVersion != history.ExpectedPlanVersion {
		return nil, ErrNodeIntegrity
	}
	var published, result any
	if history.PublishedVersion != 0 {
		saved, err := read("result", row.Result)
		if err != nil {
			return nil, err
		}
		var publication storage.RuntimePlanPublication
		if json.Unmarshal(saved, &publication) != nil || publication.ImportID != history.ImportID || publication.PlanVersion != history.PublishedVersion {
			return nil, ErrNodeIntegrity
		}
		published, result = history.PublishedVersion, saved
	}
	return []any{a.tenant, scope.project, scope.change, history.ImportID, history.ExpectedPlanVersion, history.ManifestSHA256,
		source, view, history.CreatedAt.UTC(), history.RepositoryID, history.SourceCommit, published, result}, nil
}

func (a archivedPlanData) stageRows(scope archivedPlanScope, id string) (archivedMemoryRow, []archivedMemoryRow, error) {
	ref := storage.PlanStageRef{Project: scope.project, Change: scope.change, StageID: id}
	key := planStageKey(ref)
	row, err := decodeArchiveValue[runtimePlanStage](a.records[key])
	if err != nil || row.Version > a.project[scope.project].plans[scope.change].version() {
		return nil, nil, ErrNodeIntegrity
	}
	manifest, encoded, err := openPlanStageManifest(a.keys, a.tenant, ref, row)
	clear(encoded)
	if err != nil {
		return nil, nil, err
	}
	var preview any
	if row.PreviewID != "" {
		prior, err := decodeArchiveValue[runtimePlanPreview](a.records[planPreviewKey(scope.project, scope.change, row.PreviewID)])
		if err != nil || !validPlanPreviewRecord(prior, row.PreviewID) ||
			(prior.History.ExpectedPlanVersion != row.Version && prior.History.PublishedVersion != row.Version) {
			return nil, nil, ErrNodeIntegrity
		}
		preview = row.PreviewID
	}
	var files []archivedMemoryRow
	for _, path := range slices.Sorted(maps.Keys(manifest.FileProofs)) {
		fileKey := planStageFileKey(ref, path)
		sealed, found, err := a.archivePart(fileKey, true)
		if err != nil || (found && row.PreviewID != "") {
			return nil, nil, ErrNodeIntegrity
		}
		if !found {
			continue
		}
		open := func() ([]byte, error) {
			body, err := a.keys.Open(a.tenant, ref.Project, []byte(fileKey), sealed)
			if err != nil {
				return nil, err
			}
			proof := manifest.FileProofs[path]
			if len(body) != proof.Size || contentRef(body) != proof.SHA256 {
				clear(body)
				return nil, ErrNodeIntegrity
			}
			return body, nil
		}
		body, err := open()
		clear(body)
		if err != nil {
			return nil, nil, err
		}
		files = append(files, func() ([]any, error) {
			body, err := open()
			return []any{a.tenant, ref.Project, ref.Change, ref.StageID, path, body}, err
		})
	}
	a.seen[key] = true
	stage := func() ([]any, error) {
		_, raw, err := openPlanStageManifest(a.keys, a.tenant, ref, row)
		return []any{a.tenant, ref.Project, ref.Change, ref.StageID, row.Version, raw, preview}, err
	}
	return stage, files, nil
}

func (a archivedPlanData) conflictRow(scope archivedPlanScope, id string) (archivedMemoryRow, error) {
	row, err := decodeArchiveValue[runtimePlanConflict](a.records[planConflictKey(scope.project, scope.change, id)])
	if err != nil || row.ID != id || !validPlanConflict(row.Phase, row.SourceID, row.Code) || row.LastSeen.IsZero() ||
		(row.ReviewedAt == nil && row.ReviewedBy != "") || (row.ReviewedAt != nil && (row.ReviewedAt.IsZero() || row.ReviewedBy != runtimeOwner)) ||
		len(row.Envelope) == 0 || len(row.Envelope) > maxPlanConflictMessage+128 {
		return nil, ErrNodeIntegrity
	}
	pendingKey := planConflictIndexKey(scope.project, scope.change)
	var pending []string
	if data, found := a.records[pendingKey]; found && json.Unmarshal(data, &pending) != nil {
		return nil, ErrNodeIntegrity
	}
	if slices.Contains(pending, id) != (row.ReviewedAt == nil) {
		return nil, ErrNodeIntegrity
	}
	open := func() ([]byte, error) {
		body, err := a.keys.Open(a.tenant, scope.project, planConflictBinding(scope.project, scope.change, row), row.Envelope)
		if err == nil && !validPlanConflictMessage(string(body)) {
			clear(body)
			return nil, ErrNodeIntegrity
		}
		return body, err
	}
	body, err := open()
	clear(body)
	if err != nil {
		return nil, err
	}
	var reviewed, reviewer any
	if row.ReviewedAt != nil {
		reviewed, reviewer = row.ReviewedAt.UTC(), row.ReviewedBy
	}
	return func() ([]any, error) {
		body, err := open()
		return []any{a.tenant, scope.project, scope.change, id, row.Phase, row.SourceID, row.Code, "", body, row.LastSeen.UTC(), reviewed, reviewer}, err
	}, nil
}

func (a archivedPlanData) validateIndex(fields []string) error {
	if !a.validScope(fields, 3) {
		return ErrNodeIntegrity
	}
	project, change := fields[1], fields[2]
	if fields[0] == "plan-preview-head" {
		id, err := decodeArchiveValue[string](a.records[planPreviewHeadKey(project, change)])
		if err != nil || id == "" {
			return ErrNodeIntegrity
		}
		for id != "" {
			key := planPreviewKey(project, change, id)
			row, err := decodeArchiveValue[runtimePlanPreview](a.records[key])
			if err != nil || !storage.ValidRuntimeIdentifier(id) || a.seen[key] {
				return ErrNodeIntegrity
			}
			a.seen[key] = true
			id = row.PreviousID
		}
		return nil
	}
	ids, err := decodeArchiveValue[[]string](a.records[planConflictIndexKey(project, change)])
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, id := range ids {
		row, err := decodeArchiveValue[runtimePlanConflict](a.records[planConflictKey(project, change, id)])
		if err != nil || !storage.ValidRuntimeIdentifier(id) || row.ReviewedAt != nil || seen[id] {
			return ErrNodeIntegrity
		}
		seen[id] = true
	}
	return nil
}
