// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

// maxPlanManifestBytes bounds metadata stored as a single encrypted tree leaf.
const maxPlanManifestBytes = 4 << 20

type runtimePlanStage struct {
	Version   int64
	PreviewID string `json:",omitempty"`
	Manifest  []byte
}

func planStageKey(ref storage.PlanStageRef) string {
	return "plan-stage/" + ref.Project + "/" + ref.Change + "/" + ref.StageID
}

func planStageFileKey(ref storage.PlanStageRef, path string) string {
	return "plan-stage-file/" + ref.Project + "/" + ref.Change + "/" + ref.StageID + "/" + contentRef([]byte(path))
}

// StartRuntimePlanStage stores an encrypted manifest at the current plan version.
func (s *TenantStore) StartRuntimePlanStage(ctx context.Context, key storage.ProjectKey, token string, in storage.PlanStageInput) (storage.PlanStage, error) {
	if !validProject(key) || in.Bundle.Project != key.Project {
		return storage.PlanStage{}, runtimeFault("VALIDATION", "Supply the project for this OpenSpec stage.")
	}
	if err := storage.ValidatePlanStage(in); err != nil {
		return storage.PlanStage{}, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.PlanStage, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, token)
		if err != nil {
			return storage.PlanStage{}, err
		}
		return in.Record(ctx, receipts, receipts.replayOnly, func(input storage.PlanStageInput) (storage.PlanStage, error) {
			return s.createRuntimePlanStage(ctx, tx, project, in.RequestID, input)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, planCommitError(err)
}

func (s *TenantStore) createRuntimePlanStage(ctx context.Context, tx *runtimeMutation, project runtimeProject, request string,
	in storage.PlanStageInput,
) (storage.PlanStage, error) {
	if err := s.requireKnowledgeKeys(); err != nil {
		return storage.PlanStage{}, err
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return storage.PlanStage{}, err
	}
	if len(encoded) > maxPlanManifestBytes {
		return storage.PlanStage{}, runtimeFault("TOO_LARGE", "OpenSpec stage manifest exceeds four MiB.")
	}
	plan, _, err := record[runtimePlan](ctx, tx.snapshot, runtimePlanKey(project.ID, in.Bundle.Change))
	if err != nil {
		return storage.PlanStage{}, err
	}
	stage := storage.PlanStage{StageID: "stage_" + contentRef([]byte(strconv.FormatInt(plan.version(), 10)+"\n"+string(encoded)))}
	ref := storage.PlanStageRef{Project: project.ID, Change: in.Bundle.Change, StageID: stage.StageID}
	rowKey := planStageKey(ref)
	if _, found, err := tx.snapshot.Get(ctx, rowKey); err != nil || found {
		return stage, err
	}
	manifest, err := s.contentKeys.Seal(tx.snapshot.tenant, ref.Project, []byte(rowKey), encoded)
	if err != nil {
		return storage.PlanStage{}, err
	}
	if err := tx.put(rowKey, runtimePlanStage{Version: plan.version(), Manifest: manifest}); err != nil {
		return storage.PlanStage{}, err
	}
	if request != "" {
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: storage.PlanStageStartedEvent,
			At: tx.snapshot.observedTime()}); err != nil {
			return storage.PlanStage{}, err
		}
		if err := tx.put("project/"+ref.Project, project); err != nil {
			return storage.PlanStage{}, err
		}
	}
	return stage, nil
}

// PutRuntimePlanStageFile accepts precisely the immutable file declared by a staged manifest.
func (s *TenantStore) PutRuntimePlanStageFile(ctx context.Context, key storage.ProjectKey, token string, ref storage.PlanStageRef,
	path string, body []byte, proof storage.PlanStageFileProof,
) error {
	if !validProject(key) || key.Project != ref.Project || !storage.ValidRuntimeIdentifier(ref.Change) ||
		!storage.ValidRuntimeIdentifier(ref.StageID) || storage.PlanBundleDocumentName(path) == "" || len(body) > storage.MaxPlanFileBytes {
		return runtimeFault("VALIDATION", "Supply a valid OpenSpec stage and file.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	_, err := runRuntimeReconciledCommand(ctx, s, key.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (struct{}, error) {
		if _, err := ownerProject(ctx, tx.snapshot, key, token); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, s.storeRuntimePlanStageFile(ctx, tx, ref, path, body, proof, replayOnly)
	})
	return planCommitError(err)
}

func (s *TenantStore) storeRuntimePlanStageFile(ctx context.Context, tx *runtimeMutation, ref storage.PlanStageRef, path string,
	body []byte, proof storage.PlanStageFileProof, replayOnly bool,
) error {
	stage, manifest, err := s.readRuntimePlanStage(ctx, tx.snapshot, ref)
	if err != nil {
		return err
	}
	if expected, declared := manifest.FileProofs[path]; !declared || expected != proof || proof.Size != len(body) || proof.SHA256 != contentRef(body) {
		return runtimeFault("CONFLICT", "File content does not match the staged manifest.")
	}
	if stage.PreviewID != "" {
		return nil
	}
	rowKey := planStageFileKey(ref, path)
	saved, found, err := record[[]byte](ctx, tx.snapshot, rowKey)
	if err != nil {
		return err
	}
	if found {
		content, err := s.contentKeys.Open(tx.snapshot.tenant, ref.Project, []byte(rowKey), saved)
		if err != nil {
			return err
		}
		if !bytes.Equal(content, body) {
			return ErrNodeIntegrity
		}
		return nil
	}
	if replayOnly {
		return ErrCommitUnknown
	}
	encrypted, err := s.contentKeys.Seal(tx.snapshot.tenant, ref.Project, []byte(rowKey), body)
	if err != nil {
		return err
	}
	return tx.put(rowKey, encrypted)
}

func (s *TenantStore) readRuntimePlanStage(ctx context.Context, view Snapshot, ref storage.PlanStageRef) (runtimePlanStage, storage.PlanStageInput, error) {
	var manifest storage.PlanStageInput
	if err := s.requireKnowledgeKeys(); err != nil {
		return runtimePlanStage{}, manifest, err
	}
	key := planStageKey(ref)
	stage, found, err := record[runtimePlanStage](ctx, view, key)
	if err != nil {
		return stage, manifest, err
	}
	if !found {
		return stage, manifest, runtimeFault("NOT_FOUND", "OpenSpec stage not found in the requested change.")
	}
	manifest, _, err = openPlanStageManifest(s.contentKeys, view.tenant, ref, stage)
	return stage, manifest, err
}

func openPlanStageManifest(keys *storage.ContentKeyring, tenant string, ref storage.PlanStageRef, stage runtimePlanStage) (storage.PlanStageInput, []byte, error) {
	var manifest storage.PlanStageInput
	encoded, err := keys.Open(tenant, ref.Project, []byte(planStageKey(ref)), stage.Manifest)
	if err != nil {
		return manifest, nil, err
	}
	if stage.Version < 0 || "stage_"+contentRef([]byte(strconv.FormatInt(stage.Version, 10)+"\n"+string(encoded))) != ref.StageID ||
		json.Unmarshal(encoded, &manifest) != nil || manifest.Bundle.Project != ref.Project || manifest.Bundle.Change != ref.Change ||
		storage.ValidatePlanStage(manifest) != nil {
		return manifest, nil, ErrNodeIntegrity
	}
	return manifest, encoded, nil
}

func planCommitError(err error) error {
	if errors.Is(err, ErrCommitUnknown) {
		return runtimeFault("COMMIT_UNKNOWN", "Replay the original OpenSpec request to reconcile the result.")
	}
	return err
}
