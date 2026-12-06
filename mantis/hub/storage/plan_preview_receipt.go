// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"errors"
)

var errPlanPreviewUnconfirmed = errors.New("the original OpenSpec preview could not be confirmed")

// InlinePlanPreviewCommand keeps the original preview coordinate across a
// transaction and its recovery read. Create a new command for each call.
type InlinePlanPreviewCommand struct {
	Input     PlanBundleInput
	attemptID string
}

// Record commits the optional request receipt with its immutable preview.
// Recovery can only read a published receipt or the exact legacy attempt.
func (command *InlinePlanPreviewCommand) Record(ctx context.Context, receipts ReceiptWriter, replayOnly bool,
	create func(PlanBundleInput) (PlanImportPreview, error), read func(string) (PlanImportPreview, error),
) (PlanImportPreview, error) {
	var empty PlanImportPreview
	input := command.Input
	if input.RequestID == "" {
		if replayOnly {
			if command.attemptID == "" {
				return empty, errPlanPreviewUnconfirmed
			}
			return read(command.attemptID)
		}
		command.attemptID = ""
		preview, err := create(input)
		if err == nil {
			command.attemptID = preview.ImportID
		}
		return preview, err
	}

	key := CommandKey{Project: input.Project, Principal: "@owner", Kind: PlanInlinePreviewKind, RequestID: input.RequestID}
	if err := validatePlanControlKey(key, input.Change); err != nil {
		return empty, err
	}
	// The request ID is transport metadata. The content digest, encrypted
	// manifest and compilation all use the original bundle representation.
	input.RequestID = ""
	var preview PlanImportPreview
	var fingerprint string
	ack, err := recordCommandReceipt(ctx, key, receipts, input, func(key CommandKey, receipt Receipt) error {
		fingerprint = receipt.Fingerprint
		return ValidatePlanControlReceipt(key, receipt)
	}, func() (PlanControlAcknowledgment, error) {
		if replayOnly {
			return PlanControlAcknowledgment{}, errPlanPreviewUnconfirmed
		}
		result, err := create(input)
		preview = result
		return PlanControlAcknowledgment{Change: input.Change, ID: result.ImportID}, err
	})
	if err != nil {
		return empty, err
	}
	if preview.ImportID == "" {
		preview, err = read(ack.ID)
		if err != nil {
			return empty, err
		}
	}
	if ack.Change != input.Change || ack.ID != preview.ImportID || fingerprint != preview.ManifestSHA256 {
		return empty, errors.New("OpenSpec preview does not match its request receipt")
	}
	return preview, nil
}
