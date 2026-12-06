// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const planPartPreviewResult = "preview-result"

// ApplyRuntimePlanBundle binds the publication to an inspected manifest and plan version.
func (s *Store) ApplyRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, credential string, in storage.ApplyPlanBundleInput,
	compile storage.CompilePlanBundle) (storage.RuntimePlanPublication, error) {
	var empty storage.RuntimePlanPublication
	if !validProjectKey(key) || in.Project != key.Project || !identifier.MatchString(in.Change) ||
		!identifier.MatchString(in.ImportID) || in.ExpectedPlanVersion == nil || *in.ExpectedPlanVersion < 0 ||
		!storage.ValidSHA256(in.ManifestSHA256) || compile == nil {
		return empty, fault("VALIDATION", "Supply a valid project, change, preview ID, digest and plan version.")
	}
	id := planResourceID{Plan: planID{Scope: keyForProject(key), Change: in.Change}, Reference: in.ImportID}
	return runPlanCommandWithRecovery(ctx, s, key, credential, in.ImportID, func(ctx context.Context, actor storage.RuntimeActor, project projectState, replayOnly bool) (storage.RuntimePlanPublication, error) {
		preview, err := s.readPlanPreviewRecord(ctx, id)
		if err != nil {
			return empty, err
		}
		if preview.Digest != in.ManifestSHA256 || preview.ExpectedVersion != *in.ExpectedPlanVersion {
			return empty, fault("CONFLICT", "Preview fingerprint or inspected plan version changed.")
		}
		if preview.PublishedVersion != 0 {
			return s.readPlanPublication(ctx, preview)
		}
		if replayOnly {
			return empty, mongo.ErrNoDocuments
		}
		plan, err := s.readChecklistPlan(ctx, id.Plan)
		if err != nil {
			return empty, err
		}
		if plan.ImportVersion != preview.ExpectedVersion {
			return empty, fault("VERSION_CONFLICT", "The plan changed after preview. Generate another preview.")
		}
		bundle, proofs, err := s.readPreviewSource(ctx, preview)
		if err != nil {
			return empty, err
		}
		draft, err := s.preparePlanBundle(ctx, project, plan, bundle, proofs, compile)
		if err != nil {
			return empty, err
		}
		return s.publishPlanBundle(ctx, &project, actor.ID, preview, draft, bundle.Files)
	})
}

func (s *Store) readPreviewSource(ctx context.Context, preview planPreviewDocument) (storage.PlanBundleInput, map[string]storage.PlanStageFileProof, error) {
	var empty storage.PlanBundleInput
	if len(preview.Manifest) > maxPlanManifestBytes+128 {
		return empty, nil, errors.New("MongoDB OpenSpec preview manifest is too large")
	}
	encoded, err := s.openPlanBytes(preview.ID, "preview-manifest", "", preview.Manifest)
	if err != nil {
		return empty, nil, err
	}
	defer clear(encoded)
	var source storage.PlanStageInput
	if err := json.Unmarshal(encoded, &source); err != nil {
		return empty, nil, err
	}
	if err := storage.ValidatePlanStage(source); err != nil {
		return empty, nil, err
	}
	bundle := source.Bundle
	if bundle.Project != preview.ID.Plan.Scope.Project || bundle.Change != preview.ID.Plan.Change ||
		bundle.RepositoryID != preview.RepositoryID || bundle.SourceCommit != preview.SourceCommit {
		return empty, nil, errors.New("MongoDB OpenSpec source manifest has invalid coordinates")
	}
	bundle.Files, err = s.readPlanFiles(ctx, preview.ID, planPartPreviewFile, source.FileProofs)
	if err != nil {
		return empty, nil, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return empty, nil, err
	}
	defer clear(raw)
	if bytesDigest(raw) != preview.Digest {
		return empty, nil, errors.New("MongoDB OpenSpec source bundle does not match its preview digest")
	}
	return bundle, source.FileProofs, nil
}

func (s *Store) publishPlanBundle(ctx context.Context, project *projectState, author string, preview planPreviewDocument, draft preparedPlanBundle,
	files map[string]string) (storage.RuntimePlanPublication, error) {
	var empty storage.RuntimePlanPublication
	tasks, err := s.publishChecklist(ctx, project, author, draft.plan, draft.changes)
	if err != nil {
		return empty, err
	}
	out := storage.RuntimePlanPublication{ImportID: preview.ID.Reference, PlanVersion: draft.plan.ImportVersion + 1,
		Tasks: tasks, Documents: make([]storage.DocumentMeta, 0, len(draft.files))}
	for _, file := range draft.files {
		doc, err := s.publishPlanFile(ctx, *project, author, draft.plan.ID.Change, file, []byte(files[file.Path]))
		if err != nil {
			return empty, err
		}
		out.Documents = append(out.Documents, doc)
	}
	return out, s.savePlanPublication(ctx, preview, out)
}

func (s *Store) savePlanPublication(ctx context.Context, preview planPreviewDocument, out storage.RuntimePlanPublication) error {
	body, err := json.Marshal(out)
	if err != nil {
		return err
	}
	defer clear(body)
	parts, err := s.splitPlanParts(preview.ID, planPartPreviewResult, body)
	if err != nil {
		return err
	}
	if _, err := s.db.Collection(planBundlePartCollection).InsertMany(ctx, parts); err != nil {
		return err
	}
	filter := bson.D{{Key: "_id", Value: preview.ID}, {Key: "published_version", Value: nil}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "published_version", Value: out.PlanVersion},
		{Key: "result_size", Value: len(body)}, {Key: "result_digest", Value: bytesDigest(body)}}}}
	result, err := s.db.Collection(planPreviewCollection).UpdateOne(ctx, filter, update)
	if err == nil && result.MatchedCount != 1 {
		err = errors.New("MongoDB OpenSpec preview changed during publication")
	}
	return err
}

func (s *Store) readPlanPublication(ctx context.Context, preview planPreviewDocument) (storage.RuntimePlanPublication, error) {
	body, err := s.readPlanParts(ctx, preview.ID, planPartPreviewResult, preview.ResultSize, preview.ResultDigest)
	if err != nil {
		return storage.RuntimePlanPublication{}, err
	}
	defer clear(body)
	return decodePlanPublication(preview, body)
}

func decodePlanPublication(preview planPreviewDocument, body []byte) (storage.RuntimePlanPublication, error) {
	var empty storage.RuntimePlanPublication
	var out storage.RuntimePlanPublication
	if err := json.Unmarshal(body, &out); err != nil {
		return empty, err
	}
	if out.ImportID != preview.ID.Reference || out.PlanVersion != preview.PublishedVersion || len(out.ImportedResponse) != 0 {
		return empty, errors.New("MongoDB OpenSpec apply receipt has invalid coordinates")
	}
	for _, task := range out.Tasks {
		if task.Project != preview.ID.Plan.Scope.Project || task.Change != preview.ID.Plan.Change || !identifier.MatchString(task.ID) {
			return empty, errors.New("MongoDB OpenSpec apply receipt contains a foreign task")
		}
	}
	for _, doc := range out.Documents {
		if doc.Project != preview.ID.Plan.Scope.Project || doc.Change != preview.ID.Plan.Change || doc.TaskID != "" || doc.Version <= 0 {
			return empty, errors.New("MongoDB OpenSpec apply receipt contains a foreign document")
		}
	}
	return out, nil
}
