// SPDX-License-Identifier: GPL-3.0-only

// Package assistantstore defines persistence contracts for execution conversations.
package assistantstore

import (
	"time"

	"agentflow/internal/domain"
)

// GenerationLease identifies the workspace lease held by a reaped turn.
type GenerationLease struct {
	RunID string
	Token string
}

// GenerationState reports the latest reply as seen by one history reader.
type GenerationState struct {
	ID     string
	Status string
	// Older completed replies may predate the finish timestamp.
	FinishedAt *time.Time
	// Seen records whether this reader opened the conversation after the reply.
	Seen bool
	// A stale running turn projects as interrupted before it is reaped.
	Stale bool
}

type GenerationReader interface {
	// PeekAssistantGeneration reads a turn without interrupting a live worker.
	PeekAssistantGeneration(ownerID int64, sessionID string) (domain.AssistantGeneration, bool)
	// ReapAssistantGeneration returns the recorded workspace lease only to
	// the reader that commits the transition to interrupted.
	ReapAssistantGeneration(ownerID int64, sessionID string) (domain.AssistantGeneration, GenerationLease, bool)
}

type Generations interface {
	GenerationReader
	BeginAssistantGeneration(generation domain.AssistantGeneration, pending ...domain.AssistantSession) error
	RecordAssistantGenerationWorkspaceLease(ownerID int64, sessionID, generationID, runID, token string) error
	CheckpointAssistantGeneration(generation domain.AssistantGeneration, diagnostics ...domain.AssistantDiagnostics) error
	HeartbeatAssistantGeneration(generation domain.AssistantGeneration) error
	CompletedAssistantGeneration(ownerID int64, sessionID, generationID string) (domain.AssistantGeneration, time.Time, bool)
	AssistantGenerationStatuses(readerID int64, sessionIDs []string) map[string]GenerationState
	CancelAssistantGeneration(ownerID int64, sessionID, generationID string) error
	SteerAssistantGeneration(ownerID int64, sessionID, generationID string, steer domain.AssistantSteer) error
	CloseAssistantGenerationSteering(ownerID int64, sessionID, generationID string) (*domain.AssistantSteer, error)
	PutAssistantGenerationReply(ownerID int64, generationID string, session domain.AssistantSession) error
	CommitAssistantTranscript(ownerID int64, generationID string, session domain.AssistantSession) error
	AppendUnfinishedAssistantReply(ownerID int64, sessionID, generationID string, messageCount int, message domain.AssistantMessage) (bool, error)
	AssistantDiagnostics(ownerID int64, sessionID, generationID string) (domain.AssistantDiagnostics, bool)
	CreateNativeApproval(ownerID int64, sessionID, phase string, item domain.AssistantNativeApproval) error
	NativeApproval(ownerID int64, sessionID, approvalID string) (domain.AssistantNativeApproval, bool)
	PendingNativeApprovals(ownerID int64, sessionID string) []domain.AssistantNativeApproval
	DecideNativeApproval(ownerID, actorID int64, sessionID, approvalID, decision string) error
	ReleaseNativeApproval(ownerID int64, sessionID, generationID, phase, approvalID string) error
	ReleaseNativeApprovals(ownerID int64, sessionID, generationID, phase string) error
}
