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
	BindingPending   = "pending"
	BindingClaimed   = "claimed"
	BindingConfirmed = "confirmed"
)

var (
	ErrBindingChallenge = apperr.New(apperr.Invalid, "绑定链接已失效，请回到聊天重新获取链接")
	ErrBindingForbidden = apperr.New(apperr.Forbidden, "当前账号无法使用该项目的绑定链接")
	ErrBindingNotFound  = apperr.New(apperr.NotFound, "当前账号的绑定不存在")
	ErrReceiverLease    = errors.New("notification receiver lease lost")
	ErrTrialConflict    = errors.New("notification trial request key belongs to a different operation")
	ErrTrialSuperseded  = errors.New("notification trial intent no longer matches its request")
)

type ExecutionBindingView struct {
	ConfigID    string `json:"configId"`
	Channel     string `json:"channel"`
	BotName     string `json:"botName"`
	ProjectName string `json:"projectName"`
	Sender      string `json:"sender"`
	Status      string `json:"status"`
	Command     string `json:"command,omitempty"`
}

type ExecutionBindingStore interface {
	ExecutionBindingStatus(ctx context.Context, token string, userID int64) (ExecutionBindingView, error)
	ClaimExecutionBinding(ctx context.Context, token string, userID int64) (ExecutionBindingView, error)
	ListExecutionBindings(ctx context.Context, userID int64) ([]domain.BotUserBinding, error)
	RevokeExecutionBinding(ctx context.Context, userID int64, bindingID string) error
	ListExecutionBindingRecipients(ctx context.Context, projectID, botID string) ([]domain.BotChat, error)
}

type ExecutionReceiverLease struct {
	Bot    domain.NotificationBot `json:"-"`
	Secret string                 `json:"-"`
	Slot   string                 `json:"-"`
	Owner  string                 `json:"-"`
	Epoch  int64                  `json:"-"`
	Until  time.Time              `json:"-"`
}

type ExecutionBindingEvent struct {
	EventID       string
	MessageID     string
	Channel       string
	ApplicationID string
	TenantKey     string
	SenderID      string
	SenderName    string
	ChatType      string
	Operation     string
	Code          string
}

type ExecutionBindingReply struct {
	Kind  string
	Token string `json:"-"`
}

type ExecutionReceiverStore interface {
	ListExecutionReceivers(ctx context.Context) ([]domain.NotificationBot, error)
	ClaimExecutionReceiver(ctx context.Context, candidate domain.NotificationBot, owner string) (*ExecutionReceiverLease, error)
	RenewExecutionReceiver(ctx context.Context, lease ExecutionReceiverLease, state string) (bool, error)
	ReleaseExecutionReceiver(ctx context.Context, lease ExecutionReceiverLease) error
	CheckExecutionReceiver(ctx context.Context, lease ExecutionReceiverLease, minRemaining time.Duration) error
	ApplyExecutionBindingEvent(ctx context.Context, lease ExecutionReceiverLease, event ExecutionBindingEvent) (ExecutionBindingReply, error)
}

type ExecutionTrialRequest struct {
	BotID                 string
	ProjectID             string
	TargetID              string
	RequestID             string
	ActorID               int64
	ExpectedConfigVersion int64
	AllowlistedAdmin      bool
}

type ExecutionTrialIntent struct {
	ID       string                 `json:"-"`
	Bot      domain.NotificationBot `json:"-"`
	Target   domain.BotChat         `json:"-"`
	Secret   string                 `json:"-"`
	SendKey  string                 `json:"-"`
	Deadline time.Time              `json:"-"`
}

type ExecutionTrialReceipt struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Detail string          `json:"detail,omitempty"`
	Target *domain.BotChat `json:"target,omitempty"`
}

type ExecutionTrialStore interface {
	BeginExecutionPushTrial(ctx context.Context, request ExecutionTrialRequest) (*ExecutionTrialIntent, *ExecutionTrialReceipt, error)
	FinishExecutionPushTrial(ctx context.Context, intent ExecutionTrialIntent, result ExecutionSendResult) (ExecutionTrialReceipt, error)
}
