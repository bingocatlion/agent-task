// SPDX-License-Identifier: GPL-3.0-only

// Package deliverystore defines persistence contracts for merge request delivery.
package deliverystore

import (
	"context"

	"agentflow/internal/domain"
)

type ConversationMR struct {
	domain.DeliveryMR
	RegisteredBy int64
}

// Conversation records the PRs and MRs found at the end of a project chat turn.
type Conversation interface {
	LookupMRDeliveryStates(ctx context.Context, keys []domain.MRDeliveryKey) (map[domain.MRDeliveryKey]domain.MRDeliveryState, error)
	// RegisterConversationMRs links unclaimed MRs to an issue in the supplied
	// project and adds them to its delivery list in one transaction. It returns
	// the newly registered keys. A different issue's existing link is kept.
	RegisterConversationMRs(ctx context.Context, projectID, issueID string, mrs []ConversationMR) ([]domain.MRDeliveryKey, error)
}
