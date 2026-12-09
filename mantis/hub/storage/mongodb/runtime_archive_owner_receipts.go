// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectControlReceiptRows(ctx context.Context, records map[receiptID]taskResultReceipt) ([]storage.RuntimeArchiveReceipt, error) {
	keys := slices.SortedFunc(maps.Keys(records), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveReceipt, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := records[key]
		_, agentKnown := rows.agents[agentID{Tenant: rows.tenant, Actor: key.Principal}]
		forKnownAgent := agentKnown && (key.Kind == storage.RuleOverrideWriteKind || key.Kind == storage.TaskRecoveryPreparationKind || key.Kind == storage.IdentityPresenceReceiptKind)
		forEmptyRunner := key.Kind == storage.RunnerEmptyReservationKind && key.Principal == storage.RunnerEmptyReservationPrincipal
		if _, found := rows.projects[key.Scope]; !found || row.Count != 1 || (key.Principal != "@owner" && !forKnownAgent && !forEmptyRunner) {
			return nil, errors.New("MongoDB archive control receipt has invalid coordinates")
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{Project: key.Scope.Project,
			Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt: storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}})
	}
	return out, nil
}

func (rows *mongoArchiveRows) projectPlanControlReceipts(ctx context.Context) ([]storage.RuntimeArchiveReceipt, error) {
	receipts, err := rows.projectControlReceiptRows(ctx, rows.planControlReceipts)
	if err != nil {
		return nil, err
	}
	for _, record := range receipts {
		ack, err := storage.DecodePlanControlReceipt(record.CommandKey, record.Receipt)
		if err != nil {
			return nil, err
		}
		ref := planResourceID{Plan: planID{Scope: projectID{Tenant: rows.tenant, Project: record.Project}, Change: ack.Change}, Reference: ack.ID}
		switch record.Kind {
		case storage.PlanStageStartKind:
			if _, found := rows.planDrafts.stages[ref]; !found {
				return nil, errors.New("MongoDB OpenSpec receipt references a missing stage")
			}
		case storage.PlanInlinePreviewKind:
			if preview, found := rows.planDrafts.previews[ref]; !found || preview.Digest != record.Receipt.Fingerprint {
				return nil, errors.New("MongoDB OpenSpec receipt does not match its preview")
			}
		case storage.PlanConflictReviewKind:
			if _, found := rows.planConflicts[ref]; !found {
				return nil, errors.New("MongoDB OpenSpec receipt references a missing import conflict")
			}
		}
	}
	return receipts, nil
}
