// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

const maxPlanHistoryItems = 100

type runtimePlanPreview struct {
	History    storage.PlanImportHistoryEntry
	PreviousID string `json:",omitempty"`
	Source     planEncryptedParts
	View       planEncryptedParts
	Result     planEncryptedParts `json:",omitzero"`
}

func planPreviewKey(project, change, id string) string {
	return "plan-preview/" + project + "/" + change + "/" + id
}

func planPreviewHeadKey(project, change string) string {
	return "plan-preview-head/" + project + "/" + change
}

func planPreviewPayloadKey(project, change, id, part string) string {
	return "plan-preview-data/" + project + "/" + change + "/" + id + "/" + part
}

// PreviewRuntimePlanStage compiles a complete stage and atomically replaces its uploads with a sealed preview.
func (s *TenantStore) PreviewRuntimePlanStage(ctx context.Context, key storage.ProjectKey, token string, ref storage.PlanStageRef,
	compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	if !validProject(key) || key.Project != ref.Project || !storage.ValidRuntimeIdentifier(ref.Change) || !storage.ValidRuntimeIdentifier(ref.StageID) {
		return storage.PlanImportPreview{}, runtimeFault("VALIDATION", "Supply a valid project, change and stage ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeReconciledCommand(ctx, s, key.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (storage.PlanImportPreview, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, token)
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		return s.previewRuntimeStage(ctx, tx, project, ref, compile, replayOnly)
	})
	return out, planCommitError(err)
}

func (s *TenantStore) previewRuntimeStage(ctx context.Context, tx *runtimeMutation, project runtimeProject, ref storage.PlanStageRef,
	compile storage.CompilePlanBundle, replayOnly bool,
) (storage.PlanImportPreview, error) {
	stage, manifest, err := s.readRuntimePlanStage(ctx, tx.snapshot, ref)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	if stage.PreviewID != "" {
		prior, found, err := readRuntimePlanPreview(ctx, tx.snapshot, ref.Project, ref.Change, stage.PreviewID)
		if err != nil || !found {
			if err == nil {
				err = ErrNodeIntegrity
			}
			return storage.PlanImportPreview{}, err
		}
		return readPlanPreviewView(ctx, tx.snapshot, ref.Project, ref.Change, prior)
	}
	if replayOnly {
		return storage.PlanImportPreview{}, ErrCommitUnknown
	}
	plan, _, err := record[runtimePlan](ctx, tx.snapshot, runtimePlanKey(ref.Project, ref.Change))
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	if plan.version() != stage.Version {
		return storage.PlanImportPreview{}, runtimeFault("VERSION_CONFLICT", "The plan changed while files were staged. Start a new stage.")
	}
	manifest.Bundle.Files = make(map[string]string, len(manifest.FileProofs))
	for path, proof := range manifest.FileProofs {
		fileKey := planStageFileKey(ref, path)
		sealed, found, err := record[[]byte](ctx, tx.snapshot, fileKey)
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		if !found {
			return storage.PlanImportPreview{}, runtimeFault("CONFLICT", "Upload every file before previewing the staged plan.")
		}
		content, err := s.contentKeys.Open(tx.snapshot.tenant, ref.Project, []byte(fileKey), sealed)
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		if len(content) != proof.Size || contentRef(content) != proof.SHA256 {
			return storage.PlanImportPreview{}, ErrNodeIntegrity
		}
		manifest.Bundle.Files[path] = string(content)
	}
	preview, err := s.createRuntimePlanPreview(ctx, tx, project, plan, manifest.Bundle, compile)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	stage.PreviewID = preview.ImportID
	for path := range manifest.FileProofs {
		tx.changes = append(tx.changes, Mutation{Key: planStageFileKey(ref, path), Delete: true})
	}
	return preview, tx.put(planStageKey(ref), stage)
}

// PreviewRuntimePlanBundle compiles an inline bundle using the same immutable preview as staged imports.
func (s *TenantStore) PreviewRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, token string, in storage.PlanBundleInput,
	compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	if !validProject(key) || key.Project != in.Project || !storage.ValidRuntimeIdentifier(in.Change) {
		return storage.PlanImportPreview{}, runtimeFault("VALIDATION", "Supply a valid project and change.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	// The plan version can advance before the response is recovered. Keep the
	// preview ID chosen by the original attempt rather than recomputing it.
	var attemptedImportID string
	out, err := runRuntimeReconciledCommand(ctx, s, key.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (storage.PlanImportPreview, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, token)
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		if replayOnly {
			if attemptedImportID == "" {
				return storage.PlanImportPreview{}, ErrCommitUnknown
			}
			prior, found, err := readRuntimePlanPreview(ctx, tx.snapshot, in.Project, in.Change, attemptedImportID)
			if err != nil {
				return storage.PlanImportPreview{}, err
			}
			if !found {
				return storage.PlanImportPreview{}, ErrCommitUnknown
			}
			return readPlanPreviewView(ctx, tx.snapshot, in.Project, in.Change, prior)
		}
		attemptedImportID = ""
		plan, _, err := record[runtimePlan](ctx, tx.snapshot, runtimePlanKey(in.Project, in.Change))
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		preview, err := s.createRuntimePlanPreview(ctx, tx, project, plan, in, compile)
		if err == nil {
			attemptedImportID = preview.ImportID
		}
		return preview, err
	})
	return out, planCommitError(err)
}

func planPreviewID(version int64, fingerprint string) string {
	return "import_" + contentRef([]byte(strconv.FormatInt(version, 10)+"\n"+fingerprint))
}

func (s *TenantStore) createRuntimePlanPreview(ctx context.Context, tx *runtimeMutation, project runtimeProject, plan runtimePlan,
	in storage.PlanBundleInput, compile storage.CompilePlanBundle,
) (storage.PlanImportPreview, error) {
	if err := s.requireKnowledgeKeys(); err != nil {
		return storage.PlanImportPreview{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	fingerprint := contentRef(payload)
	version := plan.version()
	if version > 0 {
		prior, found, err := readRuntimePlanPreview(ctx, tx.snapshot, in.Project, in.Change, planPreviewID(version-1, fingerprint))
		if err != nil {
			return storage.PlanImportPreview{}, err
		}
		if found && prior.History.PublishedVersion == version {
			return readPlanPreviewView(ctx, tx.snapshot, in.Project, in.Change, prior)
		}
	}
	id := planPreviewID(version, fingerprint)
	prior, found, err := readRuntimePlanPreview(ctx, tx.snapshot, in.Project, in.Change, id)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	if found {
		return readPlanPreviewView(ctx, tx.snapshot, in.Project, in.Change, prior)
	}
	outline, files, diff, err := compile(in)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	if err := inspectScyllaPlanDiff(plan, diff); err != nil {
		return storage.PlanImportPreview{}, err
	}
	// Validate with the publication path and discard its proposed mutations.
	dryRun := runtimeMutation{snapshot: tx.snapshot}
	if _, err := dryRun.importRuntimePlan(ctx, project, outline); err != nil {
		return storage.PlanImportPreview{}, err
	}
	preview := storage.PlanImportPreview{ImportID: id, ManifestSHA256: fingerprint, ExpectedPlanVersion: version, Files: files, Tasks: diff}
	return preview, s.writeRuntimePlanPreview(ctx, tx, in, outline.RepositoryID, preview, payload)
}

func inspectScyllaPlanDiff(plan runtimePlan, diff []storage.ImportTaskDiff) error {
	positions := make(map[string]int, len(diff))
	for i, item := range diff {
		positions[item.Key] = i
	}
	for _, id := range plan.Keys {
		i, found := positions[id]
		if !found {
			return runtimeFault("CONFLICT", "The manifest omitted an existing task: "+id)
		}
		diff[i].Action = "retain"
	}
	return nil
}

func (s *TenantStore) writeRuntimePlanPreview(ctx context.Context, tx *runtimeMutation, in storage.PlanBundleInput, repository string,
	preview storage.PlanImportPreview, source []byte,
) error {
	id := preview.ImportID
	current, _, err := record[string](ctx, tx.snapshot, planPreviewHeadKey(in.Project, in.Change))
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(preview)
	if err != nil {
		return err
	}
	src, err := s.putPlanParts(tx, in.Project, planPreviewPayloadKey(in.Project, in.Change, id, "source"), source)
	if err != nil {
		return err
	}
	view, err := s.putPlanParts(tx, in.Project, planPreviewPayloadKey(in.Project, in.Change, id, "view"), encoded)
	if err != nil {
		return err
	}
	row := runtimePlanPreview{History: storage.PlanImportHistoryEntry{ImportID: id, ManifestSHA256: preview.ManifestSHA256,
		ExpectedPlanVersion: preview.ExpectedPlanVersion, RepositoryID: repository, SourceCommit: in.SourceCommit,
		CreatedAt: tx.snapshot.observedTime()}, PreviousID: current, Source: src, View: view}
	if err := tx.put(planPreviewKey(in.Project, in.Change, id), row); err != nil {
		return err
	}
	return tx.put(planPreviewHeadKey(in.Project, in.Change), id)
}

func readRuntimePlanPreview(ctx context.Context, view Snapshot, project, change, id string) (runtimePlanPreview, bool, error) {
	row, found, err := record[runtimePlanPreview](ctx, view, planPreviewKey(project, change, id))
	if err != nil || !found {
		return row, found, err
	}
	if !validPlanPreviewRecord(row, id) {
		return row, false, ErrNodeIntegrity
	}
	return row, true, nil
}

func validPlanPreviewRecord(row runtimePlanPreview, id string) bool {
	history := row.History
	return history.ImportID == id && history.ExpectedPlanVersion >= 0 && id == planPreviewID(history.ExpectedPlanVersion, history.ManifestSHA256) &&
		validNodeRef(history.ManifestSHA256) && row.Source.Digest == history.ManifestSHA256 && !history.CreatedAt.IsZero() &&
		((history.PublishedVersion == 0) == (row.Result.Size == 0)) &&
		(history.PublishedVersion == 0 || history.PublishedVersion == history.ExpectedPlanVersion+1)
}

func readPlanPreviewView(ctx context.Context, view Snapshot, project, change string, row runtimePlanPreview) (storage.PlanImportPreview, error) {
	var preview storage.PlanImportPreview
	history := row.History
	key := planPreviewPayloadKey(project, change, history.ImportID, "view")
	data, err := readPlanParts(ctx, view, project, key, row.View)
	if err != nil {
		return preview, err
	}
	if json.Unmarshal(data, &preview) != nil || preview.ImportID != history.ImportID || preview.ManifestSHA256 != history.ManifestSHA256 ||
		preview.ExpectedPlanVersion != history.ExpectedPlanVersion {
		return preview, ErrNodeIntegrity
	}
	return preview, nil
}

// ListRuntimePlanImports returns the newest previews and their publication versions.
func (s *TenantStore) ListRuntimePlanImports(ctx context.Context, key storage.ProjectKey, token, change string) (_ []storage.PlanImportHistoryEntry, resultErr error) {
	if !validProject(key) || !storage.ValidRuntimeIdentifier(change) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and change.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, token); err != nil {
		return nil, err
	}
	id, _, err := record[string](ctx, view, planPreviewHeadKey(key.Project, change))
	if err != nil {
		return nil, err
	}
	out := []storage.PlanImportHistoryEntry{}
	seen := make(map[string]bool)
	for id != "" && len(out) < maxPlanHistoryItems {
		if !storage.ValidRuntimeIdentifier(id) || seen[id] {
			return nil, ErrNodeIntegrity
		}
		seen[id] = true
		row, found, err := readRuntimePlanPreview(ctx, view, key.Project, change, id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, ErrNodeIntegrity
		}
		out = append(out, row.History)
		id = row.PreviousID
	}
	return out, nil
}
