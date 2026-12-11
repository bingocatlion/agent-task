// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) startPlanStage(ctx context.Context, actor Actor, in PlanStageInput) (PlanStage, error) {
	if in.Bundle.MVPStage != nil {
		return PlanStage{}, fault("VALIDATION", "MVP stage assignments currently require the SQLite Hub.")
	}
	if err := importAccess(actor, in.Bundle.Project); err != nil {
		return PlanStage{}, err
	}
	if err := validatePlanStage(in); err != nil {
		return PlanStage{}, err
	}
	return s.planBundles().StartRuntimePlanStage(ctx, s.projectKey(in.Bundle.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) putPlanStageFile(ctx context.Context, actor Actor, in PutPlanStageFileInput) (PlanStageFile, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanStageFile{}, err
	}
	if !validID(in.Change) || !validID(in.StageID) {
		return PlanStageFile{}, fault("VALIDATION", "Supply a valid change and stage ID.")
	}
	content, err := decodePlanStageFile(in.ContentBase64)
	if err != nil {
		return PlanStageFile{}, err
	}
	proof := PlanStageFileProof{SHA256: hash(string(content)), Size: len(content)}
	err = s.planBundles().PutRuntimePlanStageFile(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.PlanStageRef, in.Path, content, proof)
	return PlanStageFile{Path: in.Path, SHA256: proof.SHA256}, err
}

func (s *PostgresRuntime) previewPlanStage(ctx context.Context, actor Actor, in PlanStageRef) (PlanImportPreview, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanImportPreview{}, err
	}
	if !validID(in.Change) || !validID(in.StageID) {
		return PlanImportPreview{}, fault("VALIDATION", "Supply a valid change and stage ID.")
	}
	key := s.projectKey(in.Project)
	preview, err := s.planBundles().PreviewRuntimePlanStage(ctx, key, actor.runtimeCredential, in, compileRuntimePlan(key))
	return preview, s.reportRuntimePlanConflict(ctx, actor, in.Project, in.Change, "preview", in.StageID, err)
}

func (s *PostgresRuntime) previewPlanBundle(ctx context.Context, actor Actor, in PlanBundleInput) (PlanImportPreview, error) {
	if in.MVPStage != nil {
		return PlanImportPreview{}, fault("VALIDATION", "MVP stage assignments currently require the SQLite Hub.")
	}
	if err := importAccess(actor, in.Project); err != nil {
		return PlanImportPreview{}, err
	}
	var size int
	for path, contents := range in.Files {
		if sanitizeMemory(contents) != contents {
			return PlanImportPreview{}, fault("VALIDATION", "Remove recognizable credentials before uploading an OpenSpec file.")
		}
		size += len(path) + len(contents)
	}
	if size > MaxInlinePlanBundleBytes {
		return PlanImportPreview{}, fault("TOO_LARGE", "Use file staging for an OpenSpec bundle larger than 2 MiB.")
	}
	key := s.projectKey(in.Project)
	preview, err := s.planBundles().PreviewRuntimePlanBundle(ctx, key, actor.runtimeCredential, in, compileRuntimePlan(key))
	return preview, s.reportRuntimePlanConflict(ctx, actor, in.Project, in.Change, "preview", "", err)
}

func compileRuntimePlan(key storage.ProjectKey) storage.CompilePlanBundle {
	return func(in PlanBundleInput) (storage.RuntimePlanImport, []ImportFile, []ImportTaskDiff, error) {
		outline, files, diff, err := parsePlanBundle(in)
		if err != nil {
			return storage.RuntimePlanImport{}, nil, nil, err
		}
		return storage.RuntimePlanImport{ProjectKey: key, Change: outline.Change, Goal: outline.Goal,
			RepositoryID: outline.RepositoryID, Digest: outline.SourceSHA256, Entries: outline.Entries}, files, diff, nil
	}
}
