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

// Sources manages source credentials independently of external execution intake.
type Sources interface {
	CreateInsightSource(domain.InsightSource, string) error
	InsightSource(string) (domain.InsightSource, error)
	InsightSources(string) ([]domain.InsightSource, error)
	ActiveInsightSource(string, time.Time) (domain.InsightSource, error)
	RevokeInsightSource(string, time.Time) error
}

// ExecutionWriter accepts observations independently of analytics read access.
type ExecutionWriter interface {
	// CommitInsightExecution reauthenticates inside the write transaction.
	// The boolean indicates an exact replay of a committed execution.
	CommitInsightExecution(ctx context.Context, sourceID, tokenHash string, execution domain.InsightExecution) (bool, error)
}

type Store interface {
	Sources
	ExecutionWriter
	InsightExecutions(context.Context, domain.AnalyticsFilter) ([]Execution, error)
}
