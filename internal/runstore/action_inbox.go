// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"time"

	"agentflow/internal/domain"
)

type RunActionInboxItem struct {
	Kind                string                          `json:"kind"`
	ProjectID           string                          `json:"projectId"`
	FailureID           string                          `json:"failureId,omitempty"`
	RunID               string                          `json:"runId"`
	RunRevision         int                             `json:"runRevision"`
	ExecutionGeneration int                             `json:"executionGeneration"`
	NodeID              string                          `json:"nodeId,omitempty"`
	Expected            *domain.NodeDecisionExpectation `json:"expected,omitempty"`
	CreatedAt           time.Time                       `json:"createdAt"`
	UpdatedAt           time.Time                       `json:"updatedAt"`
	Summary             string                          `json:"summary"`
	AllowedActions      []string                        `json:"allowedActions"`
}
