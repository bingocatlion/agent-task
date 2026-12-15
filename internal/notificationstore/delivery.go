// SPDX-License-Identifier: GPL-3.0-only

package notificationstore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

const (
	DeliveryPending               = "pending"
	DeliverySending               = "sending"
	DeliverySent                  = "sent"
	DeliveryFailed                = "failed"
	DeliveryExpired               = "expired"
	DeliveryAwaitingAuthorization = "awaiting_authorization"
	DeliveryTargetUnavailable     = "target_unavailable"
	DeliveryUnknown               = "send_unknown"
)

var (
	ErrDeliveryNotFound       = apperr.New(apperr.NotFound, "当前项目发送记录不存在")
	ErrDeliveryLease          = errors.New("notification delivery claim is stale")
	ErrDeliveryRetryUnsafe    = errors.New("notification delivery cannot be retried safely")
	ErrDeliveryGeneration     = errors.New("notification delivery generation changed")
	ErrDeliveryActionConflict = errors.New("notification request key belongs to another action")
	ErrDeliveryActionUnknown  = errors.New("notification action commit result is unknown")
)

type ExecutionSendIntent struct {
	Delivery domain.NotificationDelivery
	Bot      domain.NotificationBot
	Secret   string
}

type ExecutionSendResult struct {
	Status            string
	Detail            string
	RetryAfter        time.Duration
	ProviderMessageID string
}

// ExecutionOutbox sends only after the persisted Begin operation succeeds.
// A nil begin result means the item was settled without contacting the provider.
type ExecutionOutbox interface {
	ClaimExecutionDelivery(ctx context.Context, token string) (*domain.NotificationDelivery, error)
	BeginExecutionDelivery(ctx context.Context, claim domain.NotificationDelivery) (*ExecutionSendIntent, error)
	FinishExecutionDelivery(ctx context.Context, intent ExecutionSendIntent, result ExecutionSendResult) error
}

type DeliveryAction struct {
	Kind               string
	ActorID            int64
	RequestID          string
	ExpectedGeneration *int
	// AllowlistedAdmin comes only from the authenticated platform allowlist,
	// never the HTTP request. Stored platform roles are checked in MongoDB.
	AllowlistedAdmin bool
}
