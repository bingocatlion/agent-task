// SPDX-License-Identifier: GPL-3.0-only

package notificationstore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrHubNoticeEvent    = errors.New("unsupported Hub notification event")
	ErrHubNoticeTarget   = errors.New("Hub notification target is unavailable")
	ErrHubNoticeConflict = errors.New("Hub notification event has different data for the same source cursor")
	ErrHubNoticeNotFound = errors.New("Hub notification bot or receipt not found")
)

// HubNotices queues once per destination and Hub event cursor. Receipt
// lookups never enqueue work, including after delivery metadata is archived.
type HubNotices interface {
	EnqueueHubNotice(ctx context.Context, projectID, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error)
	LookupHubNoticeReceipt(ctx context.Context, projectID, botID string, notice domain.HubEventNotice) (domain.NotificationDelivery, error)
}
