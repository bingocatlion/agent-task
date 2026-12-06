// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
)

const (
	PlanStageStartKind      = "start-plan-stage"
	PlanInlinePreviewKind   = "preview-plan-bundle"
	PlanConflictReviewKind  = "review-plan-import-conflict"
	PlanStageStartedEvent   = "plan_stage_started"
	PlanConflictReviewEvent = "plan_import_conflict_reviewed"
)

var errPlanControlUnconfirmed = errors.New("the original OpenSpec control receipt could not be confirmed")

func (in PlanStageInput) Record(ctx context.Context, receipts ReceiptWriter, replayOnly bool, start func(PlanStageInput) (PlanStage, error)) (PlanStage, error) {
	if in.Bundle.RequestID != "" {
		return PlanStage{}, planFault("VALIDATION", "Supply the stage request ID outside of the bundle.")
	}
	if in.RequestID == "" {
		if replayOnly {
			return PlanStage{}, errPlanControlUnconfirmed
		}
		return start(in)
	}
	key := CommandKey{Project: in.Bundle.Project, Principal: "@owner", Kind: PlanStageStartKind, RequestID: in.RequestID}
	in.RequestID = ""
	if err := validatePlanControlKey(key, in.Bundle.Change); err != nil {
		return PlanStage{}, err
	}
	saved, err := recordCommandReceipt(ctx, key, receipts, in, ValidatePlanControlReceipt, func() (PlanControlAcknowledgment, error) {
		if replayOnly {
			return PlanControlAcknowledgment{}, errPlanControlUnconfirmed
		}
		stage, err := start(in)
		return PlanControlAcknowledgment{Change: in.Bundle.Change, ID: stage.StageID}, err
	})
	return PlanStage{StageID: saved.ID}, err
}

func (in ReviewPlanImportConflictInput) Record(ctx context.Context, receipts ReceiptWriter, replayOnly bool, review func() error) error {
	if in.RequestID == "" {
		if replayOnly {
			return errPlanControlUnconfirmed
		}
		return review()
	}
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: PlanConflictReviewKind, RequestID: in.RequestID}
	if err := validatePlanControlKey(key, in.Change); err != nil {
		return err
	}
	input := PlanControlAcknowledgment{Change: in.Change, ID: in.ID}
	_, err := recordCommandReceipt(ctx, key, receipts, input, ValidatePlanControlReceipt, func() (PlanControlAcknowledgment, error) {
		if replayOnly {
			return PlanControlAcknowledgment{}, errPlanControlUnconfirmed
		}
		return input, review()
	})
	return err
}

type PlanControlAcknowledgment struct {
	Change string `json:"change"`
	ID     string `json:"id"`
}

func validatePlanControlKey(key CommandKey, change string) error {
	if !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) || !ValidRuntimeIdentifier(change) {
		return &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project, change and request ID."}
	}
	return nil
}

func IsPlanControlReceipt(kind string) bool {
	return kind == PlanStageStartKind || kind == PlanConflictReviewKind || kind == PlanInlinePreviewKind
}

func ValidatePlanControlReceipt(key CommandKey, receipt Receipt) error {
	_, err := DecodePlanControlReceipt(key, receipt)
	return err
}

func DecodePlanControlReceipt(key CommandKey, receipt Receipt) (PlanControlAcknowledgment, error) {
	invalid := errors.New("invalid OpenSpec plan control receipt")
	var ack PlanControlAcknowledgment
	if !IsPlanControlReceipt(key.Kind) || key.Principal != "@owner" || !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return ack, invalid
	}
	if err := json.Unmarshal(receipt.Body, &ack); err != nil {
		return ack, err
	}
	if validatePlanControlKey(key, ack.Change) != nil || !ValidRuntimeIdentifier(ack.ID) {
		return ack, invalid
	}
	return ack, nil
}
