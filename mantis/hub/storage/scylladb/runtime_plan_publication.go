// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

// ApplyRuntimePlanBundle publishes the inspected plan and historical response at one tenant root.
func (s *TenantStore) ApplyRuntimePlanBundle(ctx context.Context, key storage.ProjectKey, token string, in storage.ApplyPlanBundleInput,
	compile storage.CompilePlanBundle,
) (storage.RuntimePlanPublication, error) {
	if !validProject(key) || key.Project != in.Project || !storage.ValidRuntimeIdentifier(in.Change) ||
		!storage.ValidRuntimeIdentifier(in.ImportID) || in.ExpectedPlanVersion == nil || *in.ExpectedPlanVersion < 0 {
		return storage.RuntimePlanPublication{}, runtimeFault("VALIDATION", "Supply the inspected change, import ID and plan version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeReconciledCommand(ctx, s, key.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (storage.RuntimePlanPublication, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, token)
		if err != nil {
			return storage.RuntimePlanPublication{}, err
		}
		return s.applyRuntimePlanPreview(ctx, tx, project, in, compile, replayOnly)
	})
	return out, planCommitError(err)
}

func (s *TenantStore) applyRuntimePlanPreview(ctx context.Context, tx *runtimeMutation, project runtimeProject, in storage.ApplyPlanBundleInput,
	compile storage.CompilePlanBundle, replayOnly bool,
) (storage.RuntimePlanPublication, error) {
	var empty storage.RuntimePlanPublication
	row, found, err := readRuntimePlanPreview(ctx, tx.snapshot, in.Project, in.Change, in.ImportID)
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, runtimeFault("NOT_FOUND", "Plan preview not found in the selected project and change.")
	}
	history := row.History
	if history.ManifestSHA256 != in.ManifestSHA256 || history.ExpectedPlanVersion != *in.ExpectedPlanVersion {
		return empty, runtimeFault("CONFLICT", "Preview fingerprint or inspected plan version changed.")
	}
	resultKey := planPreviewPayloadKey(in.Project, in.Change, in.ImportID, "result")
	if history.PublishedVersion != 0 {
		return readPlanPublication(ctx, tx.snapshot, in.Project, resultKey, row)
	}
	if replayOnly {
		return empty, ErrCommitUnknown
	}
	plan, _, err := record[runtimePlan](ctx, tx.snapshot, runtimePlanKey(in.Project, in.Change))
	if err != nil {
		return empty, err
	}
	if plan.version() != history.ExpectedPlanVersion {
		return empty, runtimeFault("VERSION_CONFLICT", "The plan changed after preview. Generate another preview.")
	}
	sourceKey := planPreviewPayloadKey(in.Project, in.Change, in.ImportID, "source")
	payload, err := readPlanParts(ctx, tx.snapshot, in.Project, sourceKey, row.Source)
	if err != nil {
		return empty, err
	}
	var bundle storage.PlanBundleInput
	if json.Unmarshal(payload, &bundle) != nil || bundle.Project != in.Project || bundle.Change != in.Change {
		return empty, ErrNodeIntegrity
	}
	outline, files, diff, err := compile(bundle)
	if err != nil {
		return empty, err
	}
	if err := inspectScyllaPlanDiff(plan, diff); err != nil {
		return empty, err
	}
	tasks, err := tx.importRuntimePlan(ctx, project, outline)
	if err != nil {
		return empty, err
	}
	docs, err := s.publishRuntimePlanDocuments(ctx, tx, bundle, files)
	if err != nil {
		return empty, err
	}
	out := storage.RuntimePlanPublication{ImportID: in.ImportID, PlanVersion: plan.version() + 1, Tasks: tasks, Documents: docs}
	encoded, err := json.Marshal(out)
	if err != nil {
		return empty, err
	}
	row.Result, err = s.putPlanParts(tx, in.Project, resultKey, encoded)
	if err != nil {
		return empty, err
	}
	row.History.PublishedVersion = out.PlanVersion
	return out, tx.put(planPreviewKey(in.Project, in.Change, in.ImportID), row)
}

func readPlanPublication(ctx context.Context, view Snapshot, project, key string, row runtimePlanPreview) (storage.RuntimePlanPublication, error) {
	var out storage.RuntimePlanPublication
	data, err := readPlanParts(ctx, view, project, key, row.Result)
	if err != nil {
		return out, err
	}
	if json.Unmarshal(data, &out) != nil || out.ImportID != row.History.ImportID || out.PlanVersion != row.History.PublishedVersion {
		return out, ErrNodeIntegrity
	}
	return out, nil
}
