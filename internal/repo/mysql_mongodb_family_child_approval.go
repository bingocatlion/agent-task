// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

type mysqlNativeFamilyControlLifecycle struct {
	*mysqlNativeFamilyWorkerLifecycle
}

var _ runstore.DetachedChildGateApprovals = (*mysqlNativeFamilyControlLifecycle)(nil)

// NewMySQLNativeFamilyControlLifecycle binds control decisions to a verified
// native family candidate. The caller is responsible for database authorization.
func NewMySQLNativeFamilyControlLifecycle(store *Store, proof MySQLMongoNativeFamilyReadback) (*mysqlNativeFamilyControlLifecycle, error) {
	lifecycle, err := NewMySQLNativeFamilyWorkerLifecycle(store, proof)
	if err != nil {
		return nil, err
	}
	return &mysqlNativeFamilyControlLifecycle{lifecycle}, nil
}

func (l *mysqlNativeFamilyControlLifecycle) CheckAuthority(ctx context.Context) error {
	_, err := l.checkPublicationBinding(ctx, l.runs.DB.WithContext(ctx))
	return err
}

func (l *mysqlNativeFamilyControlLifecycle) ApproveDetachedChildGate(decision runstore.DetachedChildGateApproval) error {
	if !strings.HasPrefix(decision.RunID, runstore.NativeRunnerChildRunPrefix) || !validMySQLChildApprovalEvidence(decision) {
		return runstore.ErrRunDecisionStale
	}
	ctx := context.Background()
	return RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			lineage, err := l.lockFamilyLineage(ctx, tx, decision.RunID, "", 0)
			if errors.Is(err, runstore.ErrRunChildConflict) {
				return runstore.ErrRunDecisionStale
			}
			if err != nil {
				return err
			}
			if len(lineage) < 2 {
				return runstore.ErrRunDecisionStale
			}
			run := lineage[len(lineage)-1]
			if run.Status != "waiting" || run.Revision != decision.Revision || run.Generation != decision.Generation ||
				!slices.ContainsFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool {
					return node.ID == decision.NodeID && node.Type == "approval"
				}) {
				return runstore.ErrRunDecisionStale
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			if run.LeaseUntil.After(now) {
				return runstore.ErrRunLeaseHeld
			}
			node, err := l.readFamilyNode(tx, run.ID, decision.NodeID)
			if errors.Is(err, runstore.ErrRunChildConflict) {
				return runstore.ErrRunDecisionStale
			}
			if err != nil {
				return err
			}
			if node.Status != "waiting_approval" || node.Approval != nil ||
				node.Attempt != decision.Approver.Attempt || node.ReworkCount != decision.Approver.ReworkCount {
				return runstore.ErrRunDecisionStale
			}
			return l.writeFamilyChildApproval(tx, run, node, decision, now)
		}, l.runs.admissionTxOptions()...)
	})
}

func (l *mysqlNativeFamilyControlLifecycle) writeFamilyChildApproval(tx *gorm.DB, run domain.Run, node domain.NodeRun,
	decision runstore.DetachedChildGateApproval, now time.Time,
) error {
	header := tx.Model(&runRow{}).Where("id = ? AND revision = ? AND execution_generation = ?", run.ID, run.Revision, run.Generation).
		Updates(map[string]any{"status": "running", "revision": run.Revision + 1, "updated_at": now,
			"owner_instance_id": "", "lease_until": nil, "human_context": decision.HumanContext, "telemetry_sequence": run.TelemetrySequence + 1})
	if header.Error != nil {
		return header.Error
	}
	if header.RowsAffected != 1 {
		return runstore.ErrRunDecisionStale
	}
	node.Status, node.FinishedAt, node.Approval = "succeeded", now, &decision.Approver
	if err := tx.Model(&runNodeRow{}).Where("run_id = ? AND node_id = ?", run.ID, node.NodeID).
		Updates(map[string]any{"status": node.Status, "payload": mustJSON(&node)}).Error; err != nil {
		return err
	}
	var sequence int64
	if err := tx.Model(&runEventRow{}).Select("COALESCE(MAX(seq), -1) + 1").Where("run_id = ?", run.ID).Scan(&sequence).Error; err != nil {
		return err
	}
	run.Status, run.HumanContext = "running", decision.HumanContext
	run.Nodes = map[string]*domain.NodeRun{node.NodeID: &node}
	event := decision.Event
	event.Timestamp = now
	if err := l.runs.notifications.enqueueRunNotifications(tx, run, event, sequence); err != nil {
		return err
	}
	if err := tx.Table("run_events").Create(runEventRowValues(run.ID, sequence, event)).Error; err != nil {
		return err
	}
	observation := decision.Telemetry
	observation.Sequence, observation.Timestamp = run.TelemetrySequence+1, now
	if err := tx.Table("run_telemetry").Create(map[string]any{
		"run_id": run.ID, "seq": observation.Sequence, "payload": mustJSON(observation),
	}).Error; err != nil {
		return err
	}
	run.Artifacts = decision.Artifacts
	return writeRunArtifacts(tx, run)
}

func validMySQLChildApprovalEvidence(d runstore.DetachedChildGateApproval) bool {
	if d.NodeID == "" || d.Revision <= 0 || d.Generation <= 0 || d.Approver.UserID <= 0 ||
		strings.TrimSpace(d.Approver.Login) == "" || d.Approver.Attempt <= 0 || d.Approver.ReworkCount < 0 ||
		d.Event.ID == "" || d.Event.RunID != d.RunID || d.Event.NodeID != d.NodeID || d.Event.Type != "gate.approved" ||
		d.Telemetry.ID == "" || d.Telemetry.RunID != d.RunID || d.Telemetry.NodeID != d.NodeID || d.Telemetry.Name != "gate.approved" ||
		len(d.Artifacts) < 1 || len(d.Artifacts) > 2 {
		return false
	}
	foundDecision, foundContext := false, false
	for _, artifact := range d.Artifacts {
		if artifact.ID == "" || artifact.RunID != d.RunID || artifact.NodeID != d.NodeID ||
			artifact.Attempt != d.Approver.Attempt || artifact.BlobID != "" || artifact.MediaType != "text/markdown" {
			return false
		}
		switch {
		case !foundDecision && artifact.Name == "decision" && artifact.Path == "decision.md":
			foundDecision = true
		case !foundContext && artifact.Name == "human-context" && artifact.Path == "human-context.md":
			foundContext = true
		default:
			return false
		}
	}
	return foundDecision
}
