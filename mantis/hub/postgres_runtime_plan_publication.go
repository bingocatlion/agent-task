// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) applyPlanBundle(ctx context.Context, actor Actor, in ApplyPlanBundleInput) (PlanImportResult, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanImportResult{}, err
	}
	if !validID(in.Change) || !validID(in.ImportID) || in.ExpectedPlanVersion == nil || *in.ExpectedPlanVersion < 0 {
		return PlanImportResult{}, fault("VALIDATION", "Supply the inspected change, import ID and plan version.")
	}
	key := s.projectKey(in.Project)
	applied, err := s.planBundles().ApplyRuntimePlanBundle(ctx, key, actor.runtimeCredential, in, compileRuntimePlan(key))
	if err != nil {
		return PlanImportResult{}, s.reportRuntimePlanConflict(ctx, actor, in.Project, in.Change, "apply", in.ImportID, err)
	}
	return planImportResult(applied)
}

func planImportResult(applied storage.RuntimePlanPublication) (PlanImportResult, error) {
	if len(applied.ImportedResponse) != 0 {
		var original PlanImportResult
		err := json.Unmarshal(applied.ImportedResponse, &original)
		return original, err
	}
	out := PlanImportResult{ImportID: applied.ImportID, PlanVersion: applied.PlanVersion, Tasks: make([]Task, 0, len(applied.Tasks)), Documents: applied.Documents}
	for _, row := range applied.Tasks {
		out.Tasks = append(out.Tasks, runtimeTask(row))
	}
	return out, nil
}

func (s *PostgresRuntime) planImportHistory(ctx context.Context, actor Actor, in PlanImportHistoryInput) ([]PlanImportHistoryEntry, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.Change) {
		return nil, fault("VALIDATION", "A valid change is required.")
	}
	return s.planBundles().ListRuntimePlanImports(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.Change)
}

func (s *PostgresRuntime) listPlanConflicts(ctx context.Context, actor Actor, in PlanImportHistoryInput) ([]PlanImportConflict, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.Change) {
		return nil, fault("VALIDATION", "A valid change is required.")
	}
	return s.planBundles().ListRuntimePlanConflicts(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.Change)
}

func (s *PostgresRuntime) reviewPlanConflict(ctx context.Context, actor Actor, in ReviewPlanImportConflictInput) (empty, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return empty{}, err
	}
	if !validID(in.Change) || !validID(in.ID) {
		return empty{}, fault("VALIDATION", "Supply a valid change and conflict ID.")
	}
	return empty{}, s.planBundles().ReviewRuntimePlanConflict(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) reportRuntimePlanConflict(ctx context.Context, actor Actor, project, change, phase, source string, err error) error {
	if err == nil || storage.IsReceiptParameterConflict(err) || !validID(change) {
		return err
	}
	f := PublicFault(err)
	if f.Code != "CONFLICT" && f.Code != "VERSION_CONFLICT" && f.Code != "DEPENDENCY_CYCLE" {
		return err
	}
	id := "import_conflict_" + hash(project+"\x00"+change+"\x00"+phase+"\x00"+source+"\x00"+f.Code+"\x00"+f.Message)
	return errors.Join(err, s.planBundles().RecordRuntimePlanConflict(ctx, s.projectKey(project), actor.runtimeCredential, change,
		PlanImportConflict{ID: id, Phase: phase, SourceID: source, Code: f.Code, Message: f.Message}))
}

func (s *PostgresRuntime) listPlanDocuments(ctx context.Context, actor Actor, scope DocumentScope) ([]DocumentMeta, error) {
	if err := projectAccess(actor, scope.Project); err != nil {
		return nil, err
	}
	return s.documents().ListRuntimePlanDocuments(ctx, s.projectKey(scope.Project), actor.runtimeCredential, scope)
}

func (s *PostgresRuntime) getPlanDocument(ctx context.Context, actor Actor, ref DocumentRef) (Document, error) {
	if err := projectAccess(actor, ref.Project); err != nil {
		return Document{}, err
	}
	return s.documents().ReadRuntimePlanDocument(ctx, s.projectKey(ref.Project), actor.runtimeCredential, ref)
}

func (s *PostgresRuntime) putDocument(ctx context.Context, actor Actor, in DocumentInput) (DocumentMeta, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return DocumentMeta{}, err
	}
	content, err := decodeDocumentInput(&in)
	if err != nil {
		return DocumentMeta{}, err
	}
	return s.documents().PutRuntimeDocument(ctx, s.projectKey(in.Project), actor.runtimeCredential, storage.RuntimeDocumentDraft{
		DocumentRef: in.DocumentRef, MediaType: in.MediaType, Content: content, ClaimToken: in.ClaimToken, RequestID: in.RequestID,
	})
}
