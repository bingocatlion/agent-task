// SPDX-License-Identifier: GPL-3.0-only
package runstore

import (
	"time"

	"agentflow/internal/domain"
)

// Evaluations persists manual evaluation history across execution instances.
// Updates are scoped to the original run and evaluation.
type Evaluations interface {
	RunEval(id string) (domain.RunEvalRecord, bool)
	LatestRunEval(runID string) (domain.RunEvalRecord, bool)
	ListRunEvals(runID string) []domain.RunEvalRecord
	StartRunEval(record domain.RunEvalRecord, staleBefore time.Time, interrupted string) (bool, error)
	SaveRunEvalFacts(runID, id string, facts domain.RunEvalFacts) (bool, error)
	// FinishRunEval writes the outcome once. With applied=false it returns
	// the stored terminal outcome, or an empty record if it was deleted.
	// A nil result records a failure.
	FinishRunEval(runID, id string, result *domain.RunEvalResult, failure string) (record domain.RunEvalRecord, applied bool, err error)
	SaveRunEvalRecommendationResults(runID, id string, recommendations []domain.RunEvalRecommendation) (domain.RunEvalRecord, error)
}

// EvaluationHTTP holds a Run's evaluation facts and history on the same
// selected adapter. Read errors must be distinguishable from missing rows.
type EvaluationHTTP interface {
	Evaluations
	ReadEvaluationRun(id string) (domain.Run, error)
	ReadRunEvalForRun(runID, id string) (domain.RunEvalRecord, bool, error)
	ReadLatestRunEval(runID string) (domain.RunEvalRecord, bool, error)
	ReadRunEvals(runID string) ([]domain.RunEvalRecord, error)
}

// SOPDetections persists the sweep cursor and expiry-based claims. Claim and
// finish are fenced to the requested run's current project scope.
type SOPDetections interface {
	// ReadSOPDetectionRun loads node state and run events for trace evidence.
	ReadSOPDetectionRun(id string) (domain.Run, error)
	ReadSOPDetectionTools(projectID, runID string, limit int) ([]domain.TelemetryEvent, error)
	PendingSOPDetectionsForWorkflows(projectID string, workflowIDs []string, since, staleBefore time.Time, limit int) ([]string, error)
	PendingSOPDetectionsExcludingWorkflows(projectID string, workflowIDs []string, since, staleBefore time.Time, limit int) ([]string, error)
	ClaimSOPDetection(projectID string, record domain.RunEvalRecord, staleBefore time.Time) (bool, error)
	OwnsSOPDetection(projectID string, record domain.RunEvalRecord) (bool, error)
	FinishSOPDetection(projectID string, record domain.RunEvalRecord) error
	ReadSOPDetectionEvaluations(runIDs []string) (map[string]domain.RunEvalRecord, error)
}
