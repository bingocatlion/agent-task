// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	planStageCollection      = "plan_stages"
	planBundlePartCollection = "plan_bundle_parts"
	planContentKeyCollection = "plan_content_keys"
	maxPlanManifestBytes     = 4 << 20
	planPartStageFile        = "stage-file"
)

type planResourceID struct {
	Plan      planID `bson:",inline"`
	Reference string `bson:"reference"`
}

type planStageDocument struct {
	ID              planResourceID `bson:"_id"`
	ExpectedVersion int64          `bson:"expected_version"`
	Manifest        []byte         `bson:"manifest"`
	PreviewID       string         `bson:"preview_id,omitempty"`
}

type planBundlePartID struct {
	Resource planResourceID `bson:",inline"`
	Kind     string         `bson:"kind"`
	Part     string         `bson:"part"`
}

type planBundlePart struct {
	ID      planBundlePartID `bson:"_id"`
	Path    string           `bson:"path,omitempty"`
	Content []byte           `bson:"content"`
}

// StartRuntimePlanStage publishes an immutable encrypted description of an upload.
func (s *Store) StartRuntimePlanStage(ctx context.Context, key storage.ProjectKey, credential string, in storage.PlanStageInput) (storage.PlanStage, error) {
	var empty storage.PlanStage
	if !validProjectKey(key) || in.Bundle.Project != key.Project {
		return empty, fault("VALIDATION", "Supply a valid project.")
	}
	if err := storage.ValidatePlanStage(in); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	request := in.RequestID
	if request == "" {
		request = in.Bundle.Change
	}
	return runTenantMutation(ctx, s, keyForProject(key), request, func(ctx context.Context) (storage.PlanStage, error) {
		actor, project, err := s.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func(input storage.PlanStageInput) (storage.PlanStage, error) {
			encoded, err := json.Marshal(input)
			if err != nil {
				return empty, err
			}
			if len(encoded) > maxPlanManifestBytes {
				return empty, fault("TOO_LARGE", "OpenSpec stage manifest exceeds four MiB.")
			}
			if err := s.usePlanContentKey(ctx, project.ID); err != nil {
				return empty, err
			}
			base := planID{Scope: project.ID, Change: input.Bundle.Change}
			plan, err := s.readChecklistPlan(ctx, base)
			if err != nil {
				return empty, err
			}
			ref := "stage_" + digestCredential(strconv.FormatInt(plan.ImportVersion, 10)+"\n"+string(encoded))
			id := planResourceID{Plan: base, Reference: ref}
			sealed, err := s.sealPlanBytes(id, "manifest", "", encoded)
			if err != nil {
				return empty, err
			}
			fields := bson.D{{Key: "expected_version", Value: plan.ImportVersion}, {Key: "manifest", Value: sealed}}
			update := bson.D{{Key: "$setOnInsert", Value: fields}}
			inserted, err := s.db.Collection(planStageCollection).UpdateByID(ctx, id, update, options.UpdateOne().SetUpsert(true))
			if err == nil && inserted.UpsertedCount != 0 && in.RequestID != "" {
				err = s.appendLeaseEvent(ctx, &project, "", actor.ID, storage.PlanStageStartedEvent, "")
			}
			return storage.PlanStage{StageID: ref}, err
		})
	})
}

// PutRuntimePlanStageFile accepts one exact file and preserves a completed stage on retries.
func (s *Store) PutRuntimePlanStageFile(ctx context.Context, key storage.ProjectKey, credential string,
	ref storage.PlanStageRef, path string, body []byte, proof storage.PlanStageFileProof) error {
	id, err := checkedPlanStageID(key, ref)
	if err != nil {
		return err
	}
	if storage.PlanBundleDocumentName(path) == "" || len(body) > storage.MaxPlanFileBytes {
		return fault("VALIDATION", "Supply a supported OpenSpec file at most one MiB.")
	}
	_, err = runPlanCommandWithRecovery(ctx, s, key, credential, ref.StageID, func(ctx context.Context, _ storage.RuntimeActor, _ projectState, replayOnly bool) (bool, error) {
		stage, manifest, err := s.readPlanStage(ctx, id)
		if err != nil {
			return false, err
		}
		expected, found := manifest.FileProofs[path]
		if !found || expected != proof || !matchesPlanFileProof(body, proof) {
			return false, fault("CONFLICT", "File content does not match the staged manifest.")
		}
		if stage.PreviewID != "" {
			return true, nil
		}
		if replayOnly {
			err := s.confirmPlanStageFile(ctx, id, path, body)
			return err == nil, err
		}
		part, err := s.newPlanFilePart(id, planPartStageFile, path, body)
		if err != nil {
			return false, err
		}
		fields := bson.D{{Key: "path", Value: part.Path}, {Key: "content", Value: part.Content}}
		_, err = s.db.Collection(planBundlePartCollection).UpdateByID(ctx, part.ID,
			bson.D{{Key: "$setOnInsert", Value: fields}}, options.UpdateOne().SetUpsert(true))
		return err == nil, err
	})
	return err
}

func (s *Store) confirmPlanStageFile(ctx context.Context, id planResourceID, path string, body []byte) error {
	key := planBundlePartID{Resource: id, Kind: planPartStageFile, Part: digestCredential(path)}
	var part planBundlePart
	if err := s.db.Collection(planBundlePartCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&part); err != nil {
		return err
	}
	if part.ID != key || part.Path != path {
		return errors.New("MongoDB staged upload has invalid coordinates")
	}
	saved, err := s.openPlanBytes(id, planPartStageFile, path, part.Content)
	if err != nil {
		return err
	}
	defer clear(saved)
	if !bytes.Equal(saved, body) {
		return errors.New("stored MongoDB upload does not match its manifest")
	}
	return nil
}

func checkedPlanStageID(key storage.ProjectKey, ref storage.PlanStageRef) (planResourceID, error) {
	if !validProjectKey(key) || ref.Project != key.Project || !identifier.MatchString(ref.Change) || !identifier.MatchString(ref.StageID) {
		return planResourceID{}, fault("VALIDATION", "Supply a valid project, change and stage ID.")
	}
	return planResourceID{Plan: planID{Scope: keyForProject(key), Change: ref.Change}, Reference: ref.StageID}, nil
}

func (s *Store) readPlanStage(ctx context.Context, id planResourceID) (planStageDocument, storage.PlanStageInput, error) {
	var row planStageDocument
	var manifest storage.PlanStageInput
	err := s.db.Collection(planStageCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, manifest, fault("NOT_FOUND", "OpenSpec stage not found in the requested change.")
	}
	if err != nil {
		return row, manifest, err
	}
	if row.ID != id || row.ExpectedVersion < 0 || len(row.Manifest) > maxPlanManifestBytes+128 ||
		(row.PreviewID != "" && !identifier.MatchString(row.PreviewID)) {
		return row, manifest, errors.New("MongoDB plan stage metadata has invalid coordinates")
	}
	body, err := s.openPlanBytes(id, "manifest", "", row.Manifest)
	if err != nil {
		return row, manifest, err
	}
	defer clear(body)
	if err := json.Unmarshal(body, &manifest); err != nil {
		return row, manifest, err
	}
	want := "stage_" + digestCredential(strconv.FormatInt(row.ExpectedVersion, 10)+"\n"+string(body))
	if id.Reference != want || manifest.Bundle.Project != id.Plan.Scope.Project || manifest.Bundle.Change != id.Plan.Change {
		return row, manifest, errors.New("MongoDB plan stage manifest has invalid coordinates")
	}
	return row, manifest, storage.ValidatePlanStage(manifest)
}

func matchesPlanFileProof(body []byte, proof storage.PlanStageFileProof) bool {
	return len(body) == proof.Size && bytesDigest(body) == proof.SHA256
}

func (s *Store) newPlanFilePart(id planResourceID, kind, path string, body []byte) (planBundlePart, error) {
	key := planBundlePartID{Resource: id, Kind: kind, Part: digestCredential(path)}
	ciphertext, err := s.sealPlanBytes(id, kind, path, body)
	return planBundlePart{ID: key, Path: path, Content: ciphertext}, err
}

func planPartFilter(id planResourceID, kind string) bson.D {
	return append(projectTaskFilter(id.Plan.Scope), bson.E{Key: "_id.change", Value: id.Plan.Change},
		bson.E{Key: "_id.reference", Value: id.Reference}, bson.E{Key: "_id.kind", Value: kind})
}
