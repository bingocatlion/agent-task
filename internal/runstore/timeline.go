// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"

	"agentflow/internal/domain"
)

// StreamPosition is the durable high-water mark for a run and its observations.
// The observation sequences can advance independently of the graph revision.
type StreamPosition struct {
	Revision          int
	LogSequence       int64
	TelemetrySequence int64
}

// StreamPositionReader is optional for timelines with independently written
// observations. It reads the same coordinates as RunStreamView without loading
// observation bodies, returning found=false only when the run is unavailable.
type StreamPositionReader interface {
	ReadRunStreamPosition(ctx context.Context, runID string) (position StreamPosition, found bool, err error)
}

type LogPage struct {
	Logs       []domain.LogRecord `json:"logs"`
	Sequence   int64              `json:"sequence"`
	NextAfter  int64              `json:"nextAfter"`
	NextBefore int64              `json:"nextBefore"`
	HasMore    bool               `json:"hasMore"`
}

type TelemetryPage struct {
	Events     []domain.TelemetryEvent `json:"events"`
	Sequence   int64                   `json:"sequence"`
	NextAfter  int64                   `json:"nextAfter"`
	NextBefore int64                   `json:"nextBefore"`
	HasMore    bool                    `json:"hasMore"`
}

// Timeline reads persisted run observations independently of the run
// mutation path. Sequence is the run's high-water mark. NextAfter and
// NextBefore are based on the returned records, so filtered pages can omit
// observations without changing their sequence numbers.
type Timeline interface {
	RunExists(id string) bool
	RunRevision(id string) (int, bool)
	RunStreamView(id string) (domain.Run, bool)
	QueryRunLogs(runID, nodeID string, after, before int64, afterSet, beforeSet bool, limit int) (LogPage, error)
	QueryRunTelemetry(runID, nodeID, adapter string, after, before int64, afterSet, beforeSet bool, limit int) (TelemetryPage, error)
	DumpRunLogs(runID, nodeID string) ([]domain.LogRecord, error)
	TelemetryEventExists(runID, eventID string) bool
	SOPDetectionTools(runID string, limit int) ([]domain.TelemetryEvent, error)
}
