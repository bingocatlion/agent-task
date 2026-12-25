// SPDX-License-Identifier: GPL-3.0-only

package runstore

import "agentflow/internal/domain"

// DetachedChildGateApprovals commits a human decision without acquiring a
// Worker lease. The store must verify the current gate and family attachment.
type DetachedChildGateApprovals interface {
	ApproveDetachedChildGate(DetachedChildGateApproval) error
}

type DetachedChildGateApproval struct {
	RunID        string
	NodeID       string
	Revision     int
	Generation   int
	Approver     domain.NodeApproval
	HumanContext string
	Artifacts    []domain.Artifact
	Event        domain.RunEvent
	Telemetry    domain.TelemetryEvent
}
