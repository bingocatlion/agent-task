// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const planPreviewCollection = "plan_previews"

type planPreviewDocument struct {
	ID               planResourceID `bson:"_id"`
	ExpectedVersion  int64          `bson:"expected_version"`
	PublishedVersion int64          `bson:"published_version,omitempty"`
	Digest           string         `bson:"digest"`
	ViewSize         int            `bson:"view_size"`
	ViewDigest       string         `bson:"view_digest"`
	ResultSize       int            `bson:"result_size,omitempty"`
	ResultDigest     string         `bson:"result_digest,omitempty"`
	Manifest         []byte         `bson:"manifest"`
	Created          time.Time      `bson:"created_at"`
	RepositoryID     string         `bson:"repository_id"`
	SourceCommit     string         `bson:"source_commit"`
}

// PreviewRuntimePlanStage completes a verified stage and removes its redundant upload parts.
func (s *Store) PreviewRuntimePlanStage(ctx context.Context, key storage.ProjectKey, credential string, ref storage.PlanStageRef,
	compile storage.CompilePlanBundle) (storage.PlanImportPreview, error) {
	var empty storage.PlanImportPreview
	id, err := checkedPlanStageID(key, ref)
	if err != nil {
		return empty, err
	}
	if compile == nil {
		return empty, fault("VALIDATION", "An OpenSpec compiler is required.")
	}
	return runPlanCommandWithRecovery(ctx, s, key, credential, ref.StageID, func(ctx context.Context, _ storage.RuntimeActor, project projectState, replayOnly bool) (storage.PlanImportPreview, error) {
		stage, manifest, err := s.readPlanStage(ctx, id)
		if err != nil {
			return empty, err
		}
		if stage.PreviewID != "" {
			preview := planResourceID{Plan: id.Plan, Reference: stage.PreviewID}
			return s.readPlanPreviewView(ctx, preview)
		}
		if replayOnly {
			return empty, mongo.ErrNoDocuments
		}
		plan, err := s.readChecklistPlan(ctx, id.Plan)
		if err != nil {
			return empty, err
		}
		if plan.ImportVersion != stage.ExpectedVersion {
			return empty, fault("VERSION_CONFLICT", "The plan changed while files were staged. Start a new stage.")
		}
		manifest.Bundle.Files, err = s.readPlanFiles(ctx, id, planPartStageFile, manifest.FileProofs)
		if err != nil {
			return empty, err
		}
		result, err := s.previewPlanBundle(ctx, project, plan, manifest.Bundle, compile)
		if err != nil {
			return empty, err
		}
		if err := s.completePlanStage(ctx, stage, result.ImportID); err != nil {
			return empty, err
		}
		return result, nil
	})
}

// PreviewRuntimePlanBundle uses the same draft identity and validation as staged upload.
func (s *Store) PreviewRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, credential string, in storage.PlanBundleInput,
	compile storage.CompilePlanBundle) (storage.PlanImportPreview, error) {
	var empty storage.PlanImportPreview
	if !validProjectKey(key) || in.Project != key.Project || !identifier.MatchString(in.Change) || compile == nil {
		return empty, fault("VALIDATION", "Supply a valid OpenSpec project, change and compiler.")
	}
	size := 0
	for path, contents := range in.Files {
		size += len(path) + len(contents)
	}
	if size > storage.MaxInlinePlanBundleBytes {
		return empty, fault("TOO_LARGE", "Use file staging for an OpenSpec bundle larger than 2 MiB.")
	}
	command := storage.InlinePlanPreviewCommand{Input: in}
	return runPlanCommandWithRecovery(ctx, s, key, credential, cmp.Or(in.RequestID, in.Change), func(ctx context.Context, _ storage.RuntimeActor, project projectState, replayOnly bool) (storage.PlanImportPreview, error) {
		scope := planID{Scope: project.ID, Change: in.Change}
		return command.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, replayOnly, func(input storage.PlanBundleInput) (storage.PlanImportPreview, error) {
			plan, err := s.readChecklistPlan(ctx, scope)
			if err != nil {
				return empty, err
			}
			return s.previewPlanBundle(ctx, project, plan, input, compile)
		}, func(id string) (storage.PlanImportPreview, error) {
			return s.readPlanPreviewView(ctx, planResourceID{Plan: scope, Reference: id})
		})
	})
}

func (s *Store) previewPlanBundle(ctx context.Context, project projectState, plan planDocument, in storage.PlanBundleInput,
	compile storage.CompilePlanBundle) (storage.PlanImportPreview, error) {
	var empty storage.PlanImportPreview
	manifest, err := planPreviewManifest(in)
	if err != nil {
		return empty, err
	}
	body, err := json.Marshal(in)
	if err != nil {
		return empty, err
	}
	digest := bytesDigest(body)
	clear(body)
	prior, found, err := s.findPlanPreview(ctx, plan.ID, digest, plan.ImportVersion)
	if err != nil {
		return empty, err
	}
	if found {
		return s.openPlanPreviewView(ctx, prior)
	}
	draft, err := s.preparePlanBundle(ctx, project, plan, in, manifest.FileProofs, compile)
	if err != nil {
		return empty, err
	}
	id := planResourceID{Plan: plan.ID, Reference: planPreviewReference(plan.ImportVersion, digest)}
	out := storage.PlanImportPreview{ImportID: id.Reference, ManifestSHA256: digest, ExpectedPlanVersion: plan.ImportVersion,
		Files: draft.files, Tasks: planTaskDiff(draft)}
	row := planPreviewDocument{ID: id, ExpectedVersion: plan.ImportVersion, Digest: digest, Created: project.LeaseClock.UTC(),
		RepositoryID: in.RepositoryID, SourceCommit: in.SourceCommit}
	return out, s.savePlanPreview(ctx, row, out, manifest, in.Files)
}

func planPreviewManifest(in storage.PlanBundleInput) (storage.PlanStageInput, error) {
	manifest := storage.PlanStageInput{Bundle: in, FileProofs: make(map[string]storage.PlanStageFileProof, len(in.Files))}
	manifest.Bundle.Files = nil
	for path, contents := range in.Files {
		if !storage.ValidTaskText(contents) {
			return storage.PlanStageInput{}, fault("VALIDATION", "Supply valid UTF-8 OpenSpec files.")
		}
		manifest.FileProofs[path] = storage.PlanStageFileProof{SHA256: digestCredential(contents), Size: len(contents)}
	}
	return manifest, storage.ValidatePlanStage(manifest)
}

type preparedPlanBundle struct {
	plan    planDocument
	files   []storage.ImportFile
	diff    []storage.ImportTaskDiff
	changes checklistChanges
}

func (s *Store) preparePlanBundle(ctx context.Context, project projectState, plan planDocument, in storage.PlanBundleInput,
	proofs map[string]storage.PlanStageFileProof,
	compile storage.CompilePlanBundle) (preparedPlanBundle, error) {
	var empty preparedPlanBundle
	outline, files, diff, err := compile(in)
	if err != nil {
		return empty, err
	}
	if keyForProject(outline.ProjectKey) != project.ID || outline.Change != in.Change || outline.RepositoryID != in.RepositoryID ||
		(in.RepositoryID != "" && outline.Digest != proofs["tasks.md"].SHA256) ||
		len(diff) != len(outline.Entries) || len(files) != len(in.Files) {
		return empty, errors.New("OpenSpec compiler returned inconsistent plan coordinates")
	}
	seenPaths := make(map[string]bool, len(files))
	for _, file := range files {
		proof, found := proofs[file.Path]
		if !found || seenPaths[file.Path] || file.Document != storage.PlanBundleDocumentName(file.Path) || file.SHA256 != proof.SHA256 {
			return empty, errors.New("OpenSpec compiler returned an unexpected file")
		}
		seenPaths[file.Path] = true
	}
	if err := storage.ValidateRuntimePlanImport(outline, true); err != nil {
		return empty, err
	}
	for i := range diff {
		if diff[i].Key != outline.Entries[i].Key {
			return empty, errors.New("OpenSpec compiler returned an unexpected task order")
		}
	}
	plan, err = s.prepareChecklistBinding(ctx, project, outline, plan)
	if err != nil {
		return empty, err
	}
	changes, err := s.prepareChecklistTasks(ctx, project, outline, true)
	if err != nil {
		return empty, err
	}
	return preparedPlanBundle{plan: plan, files: files, diff: diff, changes: changes}, nil
}

func planTaskDiff(draft preparedPlanBundle) []storage.ImportTaskDiff {
	added := make(map[string]bool, len(draft.changes.created))
	for _, entry := range draft.changes.created {
		added[entry.Value.Key] = true
	}
	diff := slices.Clone(draft.diff)
	for i := range diff {
		if !added[diff[i].Key] {
			diff[i].Action = "retain"
		} else {
			diff[i].Action = "add"
		}
	}
	return diff
}

func planPreviewReference(version int64, digest string) string {
	return "import_" + digestCredential(strconv.FormatInt(version, 10)+"\n"+digest)
}

func validPlanPreviewMetadata(row planPreviewDocument) bool {
	return row.ExpectedVersion >= 0 && (row.PublishedVersion == 0 || row.PublishedVersion > row.ExpectedVersion) &&
		storage.ValidSHA256(row.Digest) && row.ID.Reference == planPreviewReference(row.ExpectedVersion, row.Digest) &&
		!row.Created.IsZero() && (row.RepositoryID == "" || identifier.MatchString(row.RepositoryID)) &&
		storage.ValidPlanGitRevision(row.SourceCommit)
}

func (s *Store) findPlanPreview(ctx context.Context, plan planID, digest string, version int64) (planPreviewDocument, bool, error) {
	var row planPreviewDocument
	filter := append(projectTaskFilter(plan.Scope), bson.E{Key: "_id.change", Value: plan.Change}, bson.E{Key: "digest", Value: digest},
		bson.E{Key: "$or", Value: bson.A{bson.D{{Key: "expected_version", Value: version}}, bson.D{{Key: "published_version", Value: version}}}})
	query := options.FindOne().SetSort(bson.D{{Key: "published_version", Value: -1}, {Key: "created_at", Value: -1}, {Key: knowledgeCreatedSubmillisField, Value: -1}, {Key: "_id.reference", Value: 1}})
	err := s.db.Collection(planPreviewCollection).FindOne(ctx, filter, query).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, false, nil
	}
	if err != nil {
		return row, false, err
	}
	if row.ID.Plan != plan || row.Digest != digest || (row.ExpectedVersion != version && row.PublishedVersion != version) {
		return row, false, errors.New("MongoDB OpenSpec preview has invalid coordinates")
	}
	return row, true, nil
}

func (s *Store) completePlanStage(ctx context.Context, stage planStageDocument, preview string) error {
	filter := bson.D{{Key: "_id", Value: stage.ID}, {Key: "preview_id", Value: nil}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "preview_id", Value: preview}}}}
	result, err := s.db.Collection(planStageCollection).UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("MongoDB OpenSpec stage changed in its fenced transaction")
	}
	_, err = s.db.Collection(planBundlePartCollection).DeleteMany(ctx, planPartFilter(stage.ID, planPartStageFile))
	return err
}
