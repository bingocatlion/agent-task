// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimePlanBundles = (*TenantStore)(nil)

const maxPlanConflictMessage = 4096

type runtimePlanConflict struct {
	ID, Phase, SourceID, Code string
	Envelope                  []byte
	LastSeen                  time.Time
	ReviewedAt                *time.Time `json:",omitempty"`
	ReviewedBy                string     `json:",omitempty"`
}

func planConflictKey(project, change, id string) string {
	return "plan-conflict/" + project + "/" + change + "/" + id
}

func planConflictIndexKey(project, change string) string {
	return "plan-conflict-pending/" + project + "/" + change
}

func validPlanConflict(phase, source, code string) bool {
	return (phase == "preview" || phase == "apply") && (source == "" || storage.ValidRuntimeIdentifier(source)) &&
		(code == "CONFLICT" || code == "VERSION_CONFLICT" || code == "DEPENDENCY_CYCLE")
}

func validPlanConflictMessage(message string) bool {
	return len(message) > 0 && len(message) <= maxPlanConflictMessage && storage.ValidTaskText(message)
}

func planConflictBinding(project, change string, row runtimePlanConflict) []byte {
	return []byte(planConflictKey(project, change, row.ID) + "\x00" + row.Phase + "\x00" + row.SourceID + "\x00" + row.Code)
}

// RecordRuntimePlanConflict registers the latest observation of a conflict and reopens an earlier review.
func (s *TenantStore) RecordRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token, change string, in storage.PlanImportConflict) error {
	if !validProject(key) || !storage.ValidRuntimeIdentifier(change) || !storage.ValidRuntimeIdentifier(in.ID) ||
		!validPlanConflict(in.Phase, in.SourceID, in.Code) || !validPlanConflictMessage(in.Message) {
		return runtimeFault("VALIDATION", "Supply a valid change and OpenSpec import conflict.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var result struct{}
	var envelope []byte
	_, err := runRuntimeReconciledCommand(ctx, s, key.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (struct{}, error) {
		if _, err := ownerProject(ctx, tx.snapshot, key, token); err != nil {
			return result, err
		}
		if replayOnly {
			row, found, err := readRuntimePlanConflict(ctx, tx.snapshot, key.Project, change, in.ID)
			if err != nil {
				return result, err
			}
			// Review keeps the envelope. A later observation seals with a new nonce.
			if !found || !bytes.Equal(row.Envelope, envelope) {
				return result, ErrCommitUnknown
			}
			return result, nil
		}
		if err := s.requireKnowledgeKeys(); err != nil {
			return result, err
		}
		row := runtimePlanConflict{ID: in.ID, Phase: in.Phase, SourceID: in.SourceID, Code: in.Code, LastSeen: tx.snapshot.observedTime()}
		var err error
		envelope, err = s.contentKeys.Seal(key.Tenant, key.Project, planConflictBinding(key.Project, change, row), []byte(in.Message))
		if err != nil {
			return result, err
		}
		row.Envelope = envelope
		return result, recordRuntimePlanConflict(ctx, tx, key.Project, change, row)
	})
	return planCommitError(err)
}

func recordRuntimePlanConflict(ctx context.Context, tx *runtimeMutation, project, change string, row runtimePlanConflict) error {
	ids, _, err := record[[]string](ctx, tx.snapshot, planConflictIndexKey(project, change))
	if err != nil {
		return err
	}
	if index := slices.Index(ids, row.ID); index >= 0 {
		ids = slices.Delete(ids, index, index+1)
	}
	if err := tx.put(planConflictKey(project, change, row.ID), row); err != nil {
		return err
	}
	return tx.put(planConflictIndexKey(project, change), slices.Insert(ids, 0, row.ID))
}

// ListRuntimePlanConflicts reads the newest pending conflicts visible to the current Owner.
func (s *TenantStore) ListRuntimePlanConflicts(ctx context.Context, key storage.ProjectKey, token, change string) (_ []storage.PlanImportConflict, resultErr error) {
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
	ids, _, err := record[[]string](ctx, view, planConflictIndexKey(key.Project, change))
	if err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		if err := s.requireKnowledgeKeys(); err != nil {
			return nil, err
		}
	}
	out := make([]storage.PlanImportConflict, 0, min(len(ids), maxPlanHistoryItems))
	for _, id := range ids[:cap(out)] {
		row, found, err := readRuntimePlanConflict(ctx, view, key.Project, change, id)
		if err != nil {
			return nil, err
		}
		if !found || row.ReviewedAt != nil {
			return nil, ErrNodeIntegrity
		}
		body, err := s.contentKeys.Open(key.Tenant, key.Project, planConflictBinding(key.Project, change, row), row.Envelope)
		if err != nil {
			return nil, err
		}
		if !validPlanConflictMessage(string(body)) {
			return nil, ErrNodeIntegrity
		}
		out = append(out, storage.PlanImportConflict{ID: row.ID, Phase: row.Phase, SourceID: row.SourceID, Code: row.Code,
			Message: string(body), LastSeen: row.LastSeen})
	}
	return out, nil
}

func readRuntimePlanConflict(ctx context.Context, view Snapshot, project, change, id string) (runtimePlanConflict, bool, error) {
	row, found, err := record[runtimePlanConflict](ctx, view, planConflictKey(project, change, id))
	if err != nil || !found {
		return row, found, err
	}
	if row.ID != id || !storage.ValidRuntimeIdentifier(id) || !validPlanConflict(row.Phase, row.SourceID, row.Code) || row.LastSeen.IsZero() ||
		len(row.Envelope) == 0 || len(row.Envelope) > maxPlanConflictMessage+128 || (row.ReviewedAt == nil) != (row.ReviewedBy == "") {
		return row, false, ErrNodeIntegrity
	}
	return row, true, nil
}

// ReviewRuntimePlanConflict records the first confirmation for a given request ID and conflict observation.
func (s *TenantStore) ReviewRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token string, in storage.ReviewPlanImportConflictInput) error {
	if !validProject(key) || in.Project != key.Project || !storage.ValidRuntimeIdentifier(in.Change) || !storage.ValidRuntimeIdentifier(in.ID) {
		return runtimeFault("VALIDATION", "Supply a valid project, change and conflict ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (struct{}, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, token)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, in.Record(ctx, receipts, receipts.replayOnly, func() error {
			return reviewRuntimePlanConflict(ctx, tx, project, in)
		})
	}
	_, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	return planCommitError(err)
}

func reviewRuntimePlanConflict(ctx context.Context, tx *runtimeMutation, project runtimeProject, in storage.ReviewPlanImportConflictInput) error {
	row, found, err := readRuntimePlanConflict(ctx, tx.snapshot, in.Project, in.Change, in.ID)
	if err != nil {
		return err
	}
	if !found {
		return runtimeFault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
	}
	if row.ReviewedAt != nil {
		return nil
	}
	indexKey := planConflictIndexKey(in.Project, in.Change)
	ids, _, err := record[[]string](ctx, tx.snapshot, indexKey)
	if err != nil {
		return err
	}
	position := slices.Index(ids, row.ID)
	if position < 0 {
		return ErrNodeIntegrity
	}
	at := tx.snapshot.observedTime()
	row.ReviewedAt, row.ReviewedBy = &at, runtimeOwner
	if err := tx.put(planConflictKey(in.Project, in.Change, in.ID), row); err != nil {
		return err
	}
	if err := tx.put(indexKey, slices.Delete(ids, position, position+1)); err != nil {
		return err
	}
	if in.RequestID == "" {
		return nil
	}
	if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: storage.PlanConflictReviewEvent, At: at}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, project)
}
