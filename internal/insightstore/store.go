// SPDX-License-Identifier: GPL-3.0-only

// Package insightstore separates external observations from managed Runs.
package insightstore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrNotFound = errors.New("insight source unavailable")
	ErrConflict = errors.New("record ID or execution ID already exists with different content")
)

type Execution struct {
	ID, SourceID, ProjectID string
	UserID                  int64
	Value                   domain.InsightExecution
}

// SourceManagement manages credentials on behalf of authorized project users.
type SourceManagement interface {
	CreateInsightSource(domain.InsightSource, string) error
	InsightSource(string) (domain.InsightSource, error)
	InsightSources(string) ([]domain.InsightSource, error)
	RevokeInsightSource(string, time.Time) error
}

type SourceCredentialLookup interface {
	ActiveInsightSource(string, time.Time) (domain.InsightSource, error)
}

type Sources interface {
	SourceManagement
	SourceCredentialLookup
}

// ExecutionWriter accepts observations independently of analytics read access.
type ExecutionWriter interface {
	// CommitInsightExecution reauthenticates inside the write transaction.
	// The boolean indicates an exact replay of a committed execution.
	CommitInsightExecution(ctx context.Context, sourceID, tokenHash string, execution domain.InsightExecution) (bool, error)
}

// Intake authenticates source credentials and accepts their execution observations.
type Intake interface {
	SourceCredentialLookup
	ExecutionWriter
}

type Store interface {
	Sources
	ExecutionWriter
	InsightExecutions(context.Context, domain.AnalyticsFilter) ([]Execution, error)
}

// ManagementActor comes from authenticated server identity and local admin policy.
type ManagementActor struct {
	UserID           int64
	LoginName        string
	AllowlistedAdmin bool
}

// AuthorizedSourceManagement rechecks the actor in the selected authority.
type AuthorizedSourceManagement interface {
	InsightSourcesForActor(context.Context, ManagementActor, string) ([]domain.InsightSource, error)
	CreateInsightSourceForActor(context.Context, ManagementActor, domain.InsightSource, string) error
	RevokeInsightSourceForActor(context.Context, ManagementActor, string, time.Time) error
}
