// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"gorm.io/gorm"
)

// MySQLNativeFamilyChildLifecycle is the direct-child SQL publication slice
// for a verified v6 candidate. Runtime startup does not install this adapter.
type MySQLNativeFamilyChildLifecycle struct {
	runs  *RunsRepo
	proof MySQLMongoNativeFamilyReadback
}

var _ runstore.ChildLifecycle = (*MySQLNativeFamilyChildLifecycle)(nil)

func NewMySQLNativeFamilyChildLifecycle(store *Store, proof MySQLMongoNativeFamilyReadback) (*MySQLNativeFamilyChildLifecycle, error) {
	if store == nil || !store.isMySQL() || proof.Kind != "mongodb-mysql-native-family-readback" || proof.Version != 1 ||
		proof.ProjectID == "" || proof.RuntimeWriterAuthorized || len(proof.VerifiedStageSHA256) != 64 ||
		len(proof.CandidateIdentitySHA256) != 64 || len(proof.RunReadbackSHA256) != 64 {
		return nil, errors.New("MySQL native family child lifecycle requires the independently verified v6 readback")
	}
	return &MySQLNativeFamilyChildLifecycle{runs: store.RunsRepo, proof: proof}, nil
}

type mysqlNativeFamilyAttempt struct {
	ChildRunID          string    `gorm:"column:child_run_id;primaryKey"`
	ParentRunID         string    `gorm:"column:parent_run_id"`
	ParentNodeID        string    `gorm:"column:parent_node_id"`
	Attempt             int       `gorm:"column:attempt"`
	ProjectID           string    `gorm:"column:project_id"`
	WorkflowID          string    `gorm:"column:workflow_id"`
	WorkspaceRunID      string    `gorm:"column:workspace_run_id"`
	VerifiedStageSHA256 string    `gorm:"column:verified_stage_sha256"`
	RunReadbackSHA256   string    `gorm:"column:run_readback_sha256"`
	CreatedAt           time.Time `gorm:"column:created_at"`
}

func (mysqlNativeFamilyAttempt) TableName() string {
	return executionstorage.MongoMySQLLiveFamilyAttemptsTable
}

func (l *MySQLNativeFamilyChildLifecycle) CreateOrAttachChildRun(ctx context.Context, proposed domain.Run, owner string, generation, attempt int) (domain.Run, bool, error) {
	if owner == "" || generation <= 0 {
		return domain.Run{}, false, runstore.ErrRunLeaseLost
	}
	scope := proposed.ExecutionContext
	if scope.ParentRunID == "" || scope.ParentNodeID == "" || attempt <= 0 || !validMySQLDirectChildProposal(proposed) {
		return domain.Run{}, false, runstore.ErrRunChildConflict
	}
	var stored domain.Run
	var created bool
	err := RetryDeadlock(func() error {
		stored, created = domain.Run{}, false
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			parent, node, definition, err := l.lockParent(ctx, tx, scope.ParentRunID, scope.ParentNodeID, owner, generation, attempt)
			if err != nil {
				return err
			}
			if definition.SOPWorkflowID != proposed.WorkflowID || !mysqlChildWorkspaceMatches(parent, proposed) {
				return runstore.ErrRunChildConflict
			}
			if node.ChildRunID != "" {
				stored, err = l.readAttached(tx, parent, node, definition.SOPWorkflowID)
				return err
			}
			if err := l.checkNewWorkflow(tx, proposed.WorkflowSnapshot); err != nil {
				return err
			}
			stored, err = l.publishChild(tx, parent, node, definition.Name, proposed)
			created = err == nil
			return err
		}, l.runs.admissionTxOptions()...)
	})
	if err != nil {
		return domain.Run{}, false, err
	}
	return stored, created, nil
}

func (l *MySQLNativeFamilyChildLifecycle) ReadAttachedChildRun(ctx context.Context, parentID, nodeID, childID, owner string, generation, attempt int) (domain.Run, error) {
	if owner == "" || generation <= 0 {
		return domain.Run{}, runstore.ErrRunLeaseLost
	}
	if parentID == "" || nodeID == "" || childID == "" || attempt <= 0 {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	var stored domain.Run
	err := RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			parent, node, definition, err := l.lockParent(ctx, tx, parentID, nodeID, owner, generation, attempt)
			if err != nil {
				return err
			}
			if node.ChildRunID != childID {
				return runstore.ErrRunChildConflict
			}
			stored, err = l.readAttached(tx, parent, node, definition.SOPWorkflowID)
			return err
		}, l.runs.admissionTxOptions()...)
	})
	if err != nil {
		return domain.Run{}, err
	}
	return stored, nil
}

func (l *MySQLNativeFamilyChildLifecycle) lockParent(ctx context.Context, tx *gorm.DB, id, nodeID, owner string,
	generation, attempt int,
) (domain.Run, domain.NodeRun, domain.WorkflowNode, error) {
	var empty domain.Run
	var node domain.NodeRun
	var noDefinition domain.WorkflowNode
	project := l.proof.ProjectID
	completed, err := executionstorage.CheckMongoMySQLFamilyPublicationBinding(ctx, tx.Statement.ConnPool, project,
		l.proof.CandidateIdentitySHA256, l.proof.VerifiedStageSHA256)
	if err != nil {
		return empty, node, noDefinition, err
	}
	row, err := l.runs.takeOwnedRun(tx, id, owner, generation)
	if err != nil {
		return empty, node, noDefinition, err
	}
	parent := runFromRow(row)
	scope := parent.ExecutionContext
	if parent.ID != id || parent.Status != "running" || parent.AdmissionState != "held" || parent.IsWorkspace() ||
		parent.PauseRequested || parent.CancelRequested || !parent.WorkspaceCleanedAt.IsZero() ||
		scope.ProjectID != project || row.QuotaProjectID == nil || *row.QuotaProjectID != project || scope.RunID != parent.ID ||
		scope.ParentRunID != "" || scope.ParentNodeID != "" || scope.WorkspaceRunID != "" || scope.ResponsibleUserID <= 0 ||
		row.QuotaParentRunID != nil && *row.QuotaParentRunID != "" || !scope.ExecutionPinned || scope.ExecutionMode != domain.ExecutionModeRunner ||
		scope.ExecutionRunnerID == "" || scope.ExecutionPool != "" || scope.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared ||
		parent.ConcurrencyExempt || strings.HasPrefix(parent.ID, runstore.NativeRunnerChildRunPrefix) ||
		scope.TaskID != "" || scope.IssueID != "" || scope.SharedScheduleID != "" || scope.ScheduleJobID != "" || scope.EvolutionReplayID != "" {
		return empty, node, noDefinition, runstore.ErrRunChildConflict
	}
	var dispatches []runDispatchRow
	if err := tx.Where("run_id = ?", id).Limit(2).Find(&dispatches).Error; err != nil {
		return empty, node, noDefinition, err
	}
	if len(dispatches) != 1 || dispatches[0].ProjectID != project || dispatches[0].DispatchKey == "" || !dispatches[0].CreatedAt.After(completed) {
		return empty, node, noDefinition, runstore.ErrRunChildConflict
	}
	if err := l.runs.lockProjectForWork(tx, project); err != nil {
		return empty, node, noDefinition, err
	}
	var present projectRow
	if err := l.runs.locking(tx).Select("id").Where("id = ?", project).Take(&present).Error; err != nil {
		return empty, node, noDefinition, mysqlChildIdentityError(err)
	}
	if present.ID != project {
		return empty, node, noDefinition, runstore.ErrRunChildConflict
	}
	var stored runNodeRow
	if err := l.runs.locking(tx).Where("run_id = ? AND node_id = ?", id, nodeID).Take(&stored).Error; err != nil {
		return empty, node, noDefinition, mysqlChildIdentityError(err)
	}
	if err := json.Unmarshal(stored.Payload, &node); err != nil || stored.RunID != id || stored.NodeID != nodeID ||
		stored.Status != "running" || stored.Attempt != attempt || node.NodeID != nodeID || node.Status != "running" || node.Attempt != attempt {
		return empty, node, noDefinition, runstore.ErrRunChildConflict
	}
	for _, definition := range parent.WorkflowSnapshot.Nodes {
		if definition.ID == nodeID && definition.Type == "sop" {
			workflowID := strings.TrimSpace(definition.SOPWorkflowID)
			if workflowID != "" && workflowID != parent.WorkflowID {
				definition.SOPWorkflowID = workflowID
				return parent, node, definition, nil
			}
		}
	}
	return empty, node, noDefinition, runstore.ErrRunChildConflict
}

func (l *MySQLNativeFamilyChildLifecycle) checkNewWorkflow(tx *gorm.DB, proposed domain.WorkflowDefinition) error {
	if _, found, err := readGenericTemplate(l.runs.locking(tx), proposed.ID); err != nil || found {
		if err != nil {
			return err
		}
		return runstore.ErrRunChildConflict
	}
	current, found, err := (&CatalogRepo{deps: &deps{DB: tx}}).lockStoredWorkflow(proposed.ID)
	if err != nil {
		return err
	}
	// The caller can freeze the parent's selected SandboxSnapshot on the proposal.
	proposed.SandboxSnapshot = current.SandboxSnapshot
	if !found || current.ID != proposed.ID || current.Generic || current.Status != "published" ||
		!domain.CatalogVisible(current.ProjectID, current.Shared, l.proof.ProjectID) ||
		!reflect.DeepEqual(current, workflowstore.NormalizeDefinition(proposed)) {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func (l *MySQLNativeFamilyChildLifecycle) publishChild(tx *gorm.DB, parent domain.Run, node domain.NodeRun, nodeName string, child domain.Run) (domain.Run, error) {
	var zero domain.Run
	now := time.Now().UTC().Truncate(time.Millisecond)
	id := runstore.NativeRunnerChildRunID(parent.ID, node.NodeID, node.Attempt)
	publication := mysqlNativeFamilyAttempt{ChildRunID: id, ParentRunID: parent.ID, ParentNodeID: node.NodeID,
		Attempt: node.Attempt, ProjectID: l.proof.ProjectID, WorkflowID: child.WorkflowID, WorkspaceRunID: parent.ID, CreatedAt: now,
		VerifiedStageSHA256: l.proof.VerifiedStageSHA256, RunReadbackSHA256: l.proof.RunReadbackSHA256}
	if err := tx.Create(&publication).Error; err != nil {
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return zero, runstore.ErrRunChildConflict
		}
		return zero, err
	}
	child.ID, child.ExecutionContext.RunID = id, id
	child.OwnerInstanceID, child.Generation, child.LeaseUntil = "", 0, time.Time{}
	child.AdmissionState, child.QueueEnteredAt, child.ConcurrencyExempt = "", time.Time{}, parent.ConcurrencyExempt
	child.Revision, child.CreatedAt, child.UpdatedAt = 1, now, now
	child.Events = slices.Clone(child.Events)
	for i := range child.Events {
		child.Events[i].RunID = id
	}
	if err := l.runs.prepareRunAdmission(tx, &child, runRow{}, false, ""); err != nil {
		return zero, err
	}
	if child.ExecutionContext.ProjectID != parent.ExecutionContext.ProjectID || child.Status != "running" || child.AdmissionState != "held" {
		return zero, runstore.ErrRunChildConflict
	}
	if err := l.runs.persistRun(tx, child, runRow{}, domain.Task{}); err != nil {
		return zero, err
	}
	node.ChildRunID = id
	updated := tx.Model(&runNodeRow{}).Where("run_id = ? AND node_id = ? AND attempt = ? AND status = ?",
		parent.ID, node.NodeID, node.Attempt, "running").Update("payload", mustJSON(&node))
	if updated.Error != nil || updated.RowsAffected != 1 {
		if updated.Error != nil {
			return zero, updated.Error
		}
		return zero, runstore.ErrRunChildConflict
	}
	updated = tx.Model(&runRow{}).Where("id = ? AND revision = ? AND owner_instance_id = ? AND execution_generation = ? AND lease_until > UTC_TIMESTAMP(3)",
		parent.ID, parent.Revision, parent.OwnerInstanceID, parent.Generation).Updates(map[string]any{"revision": parent.Revision + 1, "updated_at": now})
	if updated.Error != nil || updated.RowsAffected != 1 {
		if updated.Error != nil {
			return zero, updated.Error
		}
		return zero, runstore.ErrRunLeaseLost
	}
	var sequence int64
	if err := tx.Raw("SELECT COALESCE(MAX(seq), -1) + 1 FROM run_events WHERE run_id = ?", parent.ID).Scan(&sequence).Error; err != nil {
		return zero, err
	}
	event := domain.RunEvent{ID: "sop-" + id, RunID: parent.ID, NodeID: node.NodeID, Type: "sop.started",
		Message: nodeName + " 启动子流程 " + child.WorkflowID, Timestamp: now}
	if err := tx.Table("run_events").Create(runEventRowValues(parent.ID, sequence, event)).Error; err != nil {
		return zero, err
	}
	return child, nil
}

func (l *MySQLNativeFamilyChildLifecycle) readAttached(tx *gorm.DB, parent domain.Run, node domain.NodeRun, workflowID string) (domain.Run, error) {
	var receipt mysqlNativeFamilyAttempt
	if err := tx.Where("child_run_id = ?", node.ChildRunID).Take(&receipt).Error; err != nil {
		return domain.Run{}, mysqlChildIdentityError(err)
	}
	if receipt.ParentRunID != parent.ID || receipt.ParentNodeID != node.NodeID || receipt.Attempt <= 0 || receipt.Attempt > node.Attempt ||
		receipt.ProjectID != l.proof.ProjectID || receipt.WorkflowID != workflowID || receipt.WorkspaceRunID != parent.ID || receipt.CreatedAt.IsZero() ||
		receipt.VerifiedStageSHA256 != l.proof.VerifiedStageSHA256 || receipt.RunReadbackSHA256 != l.proof.RunReadbackSHA256 ||
		receipt.ChildRunID != node.ChildRunID || receipt.ChildRunID != runstore.NativeRunnerChildRunID(parent.ID, node.NodeID, receipt.Attempt) {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	row, err := l.runs.takeRunForUpdate(tx, receipt.ChildRunID)
	if err != nil {
		return domain.Run{}, mysqlChildIdentityError(err)
	}
	child := runFromRow(row)
	if row.QuotaParentRunID == nil || *row.QuotaParentRunID != parent.ID || row.QuotaProjectID == nil || *row.QuotaProjectID != receipt.ProjectID ||
		child.ID != receipt.ChildRunID ||
		child.ExecutionContext.RunID != child.ID || child.ExecutionContext.ParentNodeID != node.NodeID ||
		child.WorkflowID != workflowID || child.WorkflowSnapshot.ID != workflowID ||
		!child.CreatedAt.Equal(receipt.CreatedAt) || !mysqlChildWorkspaceMatches(parent, child) {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	if err := l.runs.loadRunNodesFrom(tx, &child); err != nil {
		return domain.Run{}, err
	}
	if len(child.Nodes) != len(child.WorkflowSnapshot.Nodes) {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	for _, definition := range child.WorkflowSnapshot.Nodes {
		if child.Nodes[definition.ID] == nil || child.Nodes[definition.ID].NodeID != definition.ID {
			return domain.Run{}, runstore.ErrRunChildConflict
		}
	}
	return child, nil
}

func validMySQLDirectChildProposal(run domain.Run) bool {
	if run.Kind != "" || run.Status != "running" || run.WorkflowID == "" || run.WorkflowID == domain.FreeCollaborationWorkflowID ||
		run.WorkflowSnapshot.ID != run.WorkflowID ||
		run.WorkflowSnapshot.Generic || len(run.Nodes) != len(run.WorkflowSnapshot.Nodes) || len(run.Logs) != 0 || len(run.Telemetry) != 0 ||
		len(run.Artifacts) != 0 || run.CancelRequested || run.PauseRequested || !run.WorkspaceCleanedAt.IsZero() ||
		run.WorkspaceHost != "" || run.WorkspaceRoot != "" || run.SandboxID != "" || run.WorkspaceEditorID != 0 ||
		!run.WorkspaceEditUntil.IsZero() || !run.WorkspaceCleanupNotBefore.IsZero() || run.IssueDispatchGeneration != 0 {
		return false
	}
	for _, definition := range run.WorkflowSnapshot.Nodes {
		node := run.Nodes[definition.ID]
		if node == nil || node.NodeID != definition.ID || node.Status != "pending" || node.Attempt != 0 || node.ChildRunID != "" {
			return false
		}
	}
	return true
}

func mysqlChildWorkspaceMatches(parent, child domain.Run) bool {
	root, scope := parent.ExecutionContext, child.ExecutionContext
	return scope.ParentRunID == parent.ID && scope.WorkspaceRunID == parent.ID && scope.ProjectID == root.ProjectID &&
		scope.ResponsibleUserID == root.ResponsibleUserID && scope.ExecutionRunnerID == root.ExecutionRunnerID &&
		scope.TraceID == root.TraceID && scope.ExecutionMode == root.ExecutionMode && scope.ExecutionPool == root.ExecutionPool &&
		scope.ExecutionPinned == root.ExecutionPinned && scope.RunnerWorkspaceLayout == root.RunnerWorkspaceLayout &&
		scope.Purpose == root.Purpose && scope.IssueID == root.IssueID && scope.IssueNumber == root.IssueNumber && scope.TaskID == root.TaskID &&
		scope.SharedScheduleID == root.SharedScheduleID && scope.SharedScheduleVersion == root.SharedScheduleVersion &&
		scope.ScheduleJobID == root.ScheduleJobID && scope.EvolutionReplayID == root.EvolutionReplayID &&
		child.WorkflowSnapshot.SandboxProfileID == parent.WorkflowSnapshot.SandboxProfileID &&
		reflect.DeepEqual(child.WorkflowSnapshot.SandboxSnapshot, parent.WorkflowSnapshot.SandboxSnapshot) &&
		slices.Equal(child.RepositoryContexts(), parent.RepositoryContexts())
}

func mysqlChildIdentityError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return runstore.ErrRunChildConflict
	}
	return err
}
