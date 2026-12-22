// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrRunFailureInvalid   = errors.New("invalid run failure acknowledgement")
	ErrRunFailureStale     = errors.New("run failure changed before acknowledgement")
	ErrRunFailureForbidden = errors.New("run failure acknowledgement denied")
	ErrRunFailureNotFound  = errors.New("run not found")
)

type RunFailureAcknowledgement struct {
	ProjectID           string                          `json:"projectId"`
	FailureID           string                          `json:"failureId"`
	NodeID              string                          `json:"nodeId,omitempty"`
	Expected            *domain.NodeDecisionExpectation `json:"expected,omitempty"`
	RunRevision         *int                            `json:"runRevision"`
	ExecutionGeneration *int                            `json:"executionGeneration"`
}

func (a RunFailureAcknowledgement) Valid() bool {
	id, err := hex.DecodeString(a.FailureID)
	if err != nil || len(id) != 16 || hex.EncodeToString(id) != a.FailureID || a.ProjectID == "" ||
		len(a.ProjectID) > 191 || strings.TrimSpace(a.ProjectID) != a.ProjectID || len(a.NodeID) > 191 ||
		a.RunRevision == nil || *a.RunRevision < 0 || a.ExecutionGeneration == nil || *a.ExecutionGeneration < 0 {
		return false
	}
	if a.NodeID == "" {
		return a.Expected == nil
	}
	return a.Expected != nil && a.Expected.Status == "failed" && a.Expected.Attempt >= 0 && a.Expected.ReworkCount >= 0
}

type RunFailureReceipt struct {
	FailureID      string    `json:"failureId"`
	AcknowledgedAt time.Time `json:"acknowledgedAt"`
}
