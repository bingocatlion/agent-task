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
	"gorm.io/gorm/clause"
)

// MySQLNativeFamilyChildLifecycle publishes native SQL children for a verified
// v6 candidate. Runtime startup does not install this adapter.
type MySQLNativeFamilyChildLifecycle struct {
	runs             *RunsRepo
	proof            MySQLMongoNativeFamilyReadback
	runtimeAuthority *executionstorage.MongoMySQLReverseHandoffReceipt
	apiAuthority     *executionstorage.MongoMySQLNativeFamilyAPIAuthority
}

// IssueRecords is the same Issue authority used by the verified SQL runtime.
func (l *MySQLNativeFamilyChildLifecycle) IssueRecords() *IssuesRepo {
	return l.runs.IssueRecords()
}

var (
	_ runstore.ChildLifecycle = (*MySQLNativeFamilyChildLifecycle)(nil)
	_ runstore.Leases         = (*MySQLNativeFamilyChildLifecycle)(nil)
)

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
	if scope.ParentRunID == "" || scope.ParentNodeID == "" || attempt <= 0 || !validMySQLChildProposal(proposed) {
		return domain.Run{}, false, runstore.ErrRunChildConflict
	}
	var stored domain.Run
	var created bool
	err := RetryDeadlock(func() error {
		stored, created = domain.Run{}, false
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			lineage, node, definition, err := l.lockFamilyParent(ctx, tx, scope.ParentRunID, scope.ParentNodeID, owner, generation, attempt)
			if err != nil {
				return err
			}
			root, parent := lineage[0], lineage[len(lineage)-1]
			if definition.SOPWorkflowID != proposed.WorkflowID || len(lineage) >= runstore.NativeRunnerChildMaxLineage ||
				!mysqlChildWorkspaceMatches(root, parent, proposed) || slices.ContainsFunc(lineage, func(run domain.Run) bool {
				return run.WorkflowID == proposed.WorkflowID
			}) {
				return runstore.ErrRunChildConflict
			}
			if node.ChildRunID != "" {
				stored, err = l.readAttached(tx, root, parent, node, definition.SOPWorkflowID)
				return err
			}
			if err := l.checkNewWorkflow(tx, proposed.WorkflowSnapshot); err != nil {
				return err
			}
			stored, err = l.publishChild(tx, root, parent, node, definition.Name, proposed)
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
			lineage, node, definition, err := l.lockFamilyParent(ctx, tx, parentID, nodeID, owner, generation, attempt)
			if err != nil {
				return err
			}
			if node.ChildRunID != childID {
				return runstore.ErrRunChildConflict
			}
			stored, err = l.readAttached(tx, lineage[0], lineage[len(lineage)-1], node, definition.SOPWorkflowID)
			return err
		}, l.runs.admissionTxOptions()...)
	})
	if err != nil {
		return domain.Run{}, err
	}
	return stored, nil
}

func (l *MySQLNativeFamilyChildLifecycle) lockFamilyParent(ctx context.Context, tx *gorm.DB, id, nodeID, owner string,
	generation, attempt int,
) ([]domain.Run, domain.NodeRun, domain.WorkflowNode, error) {
	var noDefinition domain.WorkflowNode
	lineage, err := l.lockFamilyLineage(ctx, tx, id, owner, generation)
	if err != nil {
		return nil, domain.NodeRun{}, noDefinition, err
	}
	parent := lineage[len(lineage)-1]
	node, err := l.readFamilyNode(tx, parent.ID, nodeID)
	if err != nil {
		return nil, node, noDefinition, err
	}
	if parent.Status != "running" || node.Status != "running" || node.Attempt != attempt {
		return nil, node, noDefinition, runstore.ErrRunChildConflict
	}
	for _, definition := range parent.WorkflowSnapshot.Nodes {
		if definition.ID == nodeID && definition.Type == "sop" {
			workflowID := strings.TrimSpace(definition.SOPWorkflowID)
			if workflowID != "" && workflowID != parent.WorkflowID {
				definition.SOPWorkflowID = workflowID
				return lineage, node, definition, nil
			}
		}
	}
	return nil, node, noDefinition, runstore.ErrRunChildConflict
}

func (l *MySQLNativeFamilyChildLifecycle) lockFamilyLineage(ctx context.Context, tx *gorm.DB, id, owner string, generation int) ([]domain.Run, error) {
	completed, err := l.checkPublicationBinding(ctx, tx)
	if err != nil {
		return nil, err
	}
	ids, err := l.familyAncestorIDs(tx, id)
	if err != nil {
		return nil, err
	}
	lineage := make([]domain.Run, 0, len(ids))
	parentID := ""
	for _, currentID := range ids {
		var row runRow
		if currentID == id && owner != "" {
			row, err = l.runs.takeOwnedRun(tx, currentID, owner, generation)
		} else {
			row, err = l.runs.takeRunForUpdate(tx, currentID)
		}
		if err != nil {
			return nil, mysqlChildIdentityError(err)
		}
		run := runFromRow(row)
		if !l.validFamilyAncestor(run, row, currentID, parentID) {
			return nil, runstore.ErrRunChildConflict
		}
		if parentID == "" {
			if err := l.lockFamilyRoot(tx, run, completed); err != nil {
				return nil, err
			}
		} else {
			parent := lineage[len(lineage)-1]
			node, err := l.readFamilyNode(tx, parent.ID, run.ExecutionContext.ParentNodeID)
			if err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(parent.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
				return definition.ID == node.NodeID && definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) == run.WorkflowID
			}) || slices.ContainsFunc(lineage, func(ancestor domain.Run) bool { return ancestor.WorkflowID == run.WorkflowID }) {
				return nil, runstore.ErrRunChildConflict
			}
			if err := l.checkFamilyChildAttachment(tx, lineage[0], parent, node, run.WorkflowID, row, run); err != nil {
				return nil, err
			}
		}
		lineage = append(lineage, run)
		parentID = currentID
	}
	return lineage, nil
}

func (l *MySQLNativeFamilyChildLifecycle) checkPublicationBinding(ctx context.Context, tx *gorm.DB) (time.Time, error) {
	if l.runtimeAuthority != nil {
		if err := executionstorage.CheckMongoMySQLNativeFamilyRuntimeBinding(ctx, tx.Statement.ConnPool, *l.runtimeAuthority); err != nil {
			return time.Time{}, err
		}
	}
	if l.apiAuthority != nil {
		if err := executionstorage.CheckMongoMySQLNativeFamilyAPIBinding(ctx, tx.Statement.ConnPool, *l.apiAuthority); err != nil {
			return time.Time{}, err
		}
	}
	return executionstorage.CheckMongoMySQLFamilyPublicationBinding(ctx, tx.Statement.ConnPool, l.proof.ProjectID,
		l.proof.CandidateIdentitySHA256, l.proof.VerifiedStageSHA256)
}

// Discover the parent-ID chain without locks, then revalidate the same chain
// under locks acquired from the root down. The first read supplies no proof.
func (l *MySQLNativeFamilyChildLifecycle) familyAncestorIDs(tx *gorm.DB, id string) ([]string, error) {
	var ids []string
	for current := id; current != ""; {
		if len(ids) == runstore.NativeRunnerChildMaxLineage || slices.Contains(ids, current) {
			return nil, runstore.ErrRunChildConflict
		}
		var row runRow
		if err := tx.Select("id", "quota_parent_run_id").Where("id = ?", current).Take(&row).Error; err != nil {
			if current == id && errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, runstore.ErrRunLeaseLost
			}
			return nil, mysqlChildIdentityError(err)
		}
		ids = append(ids, current)
		current = mysqlFamilyParentID(row)
	}
	slices.Reverse(ids)
	return ids, nil
}

func mysqlFamilyParentID(row runRow) string {
	if row.QuotaParentRunID == nil {
		return ""
	}
	return *row.QuotaParentRunID
}

func (l *MySQLNativeFamilyChildLifecycle) validFamilyAncestor(run domain.Run, row runRow, id, parentID string) bool {
	scope := run.ExecutionContext
	return run.ID == id && (run.Status == "running" || run.Status == "waiting") && run.AdmissionState == "held" && !run.IsWorkspace() &&
		!run.PauseRequested && !run.CancelRequested && run.WorkspaceCleanedAt.IsZero() &&
		row.QuotaBucket != nil && *row.QuotaBucket == runAdmissionBucketKey(run) &&
		scope.ProjectID == l.proof.ProjectID && row.QuotaProjectID != nil && *row.QuotaProjectID == scope.ProjectID &&
		scope.RunID == run.ID && scope.ParentRunID == parentID && mysqlFamilyParentID(row) == parentID
}

func (l *MySQLNativeFamilyChildLifecycle) lockFamilyRoot(tx *gorm.DB, run domain.Run, completed time.Time) error {
	scope := run.ExecutionContext
	if scope.ParentNodeID != "" || scope.WorkspaceRunID != "" || scope.ResponsibleUserID <= 0 || !scope.ExecutionPinned ||
		scope.ExecutionMode != domain.ExecutionModeRunner || scope.ExecutionRunnerID == "" || scope.ExecutionPool != "" ||
		scope.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared || strings.HasPrefix(run.ID, runstore.NativeRunnerChildRunPrefix) ||
		scope.TaskID != "" || scope.IssueID != "" || scope.SharedScheduleID != "" || scope.ScheduleJobID != "" || scope.EvolutionReplayID != "" {
		return runstore.ErrRunChildConflict
	}
	var dispatches []runDispatchRow
	if err := tx.Where("run_id = ?", run.ID).Limit(2).Find(&dispatches).Error; err != nil {
		return err
	}
	if len(dispatches) != 1 || dispatches[0].ProjectID != scope.ProjectID || dispatches[0].DispatchKey == "" || !dispatches[0].CreatedAt.After(completed) {
		return runstore.ErrRunChildConflict
	}
	present, err := readLockedProjectForWork(mysqlNativeFamilyReadLock(tx), scope.ProjectID)
	if err != nil {
		return err
	}
	if !present {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func (l *MySQLNativeFamilyChildLifecycle) readFamilyNode(tx *gorm.DB, runID, nodeID string) (domain.NodeRun, error) {
	var stored runNodeRow
	if err := l.runs.locking(tx).Where("run_id = ? AND node_id = ?", runID, nodeID).Take(&stored).Error; err != nil {
		return domain.NodeRun{}, mysqlChildIdentityError(err)
	}
	var node domain.NodeRun
	if err := json.Unmarshal(stored.Payload, &node); err != nil || stored.RunID != runID || stored.NodeID != nodeID ||
		node.NodeID != nodeID || node.Status != stored.Status || node.Attempt != stored.Attempt {
		return domain.NodeRun{}, runstore.ErrRunChildConflict
	}
	return node, nil
}

func (l *MySQLNativeFamilyChildLifecycle) checkNewWorkflow(tx *gorm.DB, proposed domain.WorkflowDefinition) error {
	if _, found, err := readGenericTemplate(mysqlNativeFamilyReadLock(tx), proposed.ID); err != nil || found {
		if err != nil {
			return err
		}
		return runstore.ErrRunChildConflict
	}
	current, found, err := readStoredWorkflow(mysqlNativeFamilyReadLock(tx), proposed.ID)
	if err != nil {
		return err
	}
	// The caller can freeze the parent's selected SandboxSnapshot on the proposal.
	proposed.SandboxSnapshot = current.SandboxSnapshot
	if len(proposed.ExecutorDefaults) == 0 && len(current.ExecutorDefaults) == 0 {
		proposed.ExecutorDefaults = current.ExecutorDefaults
	}
	if !found || current.ID != proposed.ID || current.Generic || current.Status != "published" ||
		!domain.CatalogVisible(current.ProjectID, current.Shared, l.proof.ProjectID) ||
		!reflect.DeepEqual(current, workflowstore.NormalizeDefinition(proposed)) {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func (l *MySQLNativeFamilyChildLifecycle) publishChild(tx *gorm.DB, root, parent domain.Run, node domain.NodeRun, nodeName string, child domain.Run) (domain.Run, error) {
	var zero domain.Run
	now := time.Now().UTC().Truncate(time.Millisecond)
	id := runstore.NativeRunnerChildRunID(parent.ID, node.NodeID, node.Attempt)
	publication := mysqlNativeFamilyAttempt{ChildRunID: id, ParentRunID: parent.ID, ParentNodeID: node.NodeID,
		Attempt: node.Attempt, ProjectID: l.proof.ProjectID, WorkflowID: child.WorkflowID, WorkspaceRunID: root.ID, CreatedAt: now,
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
	if child.ExecutionContext.ProjectID != parent.ExecutionContext.ProjectID || child.Status != "running" ||
		child.AdmissionState != "held" || child.ConcurrencyExempt != parent.ConcurrencyExempt {
		return zero, runstore.ErrRunChildConflict
	}
	if err := l.runs.persistRunWithProjectLock(tx, child, runRow{}, domain.Task{}, nil); err != nil {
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

func (l *MySQLNativeFamilyChildLifecycle) readAttached(tx *gorm.DB, root, parent domain.Run, node domain.NodeRun, workflowID string) (domain.Run, error) {
	row, err := l.runs.takeRunForUpdate(tx, node.ChildRunID)
	if err != nil {
		return domain.Run{}, mysqlChildIdentityError(err)
	}
	child := runFromRow(row)
	if err := l.checkFamilyChildAttachment(tx, root, parent, node, workflowID, row, child); err != nil {
		return domain.Run{}, err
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

func (l *MySQLNativeFamilyChildLifecycle) checkFamilyChildAttachment(tx *gorm.DB, root, parent domain.Run, node domain.NodeRun,
	workflowID string, row runRow, child domain.Run,
) error {
	if node.ChildRunID == "" || child.ID != node.ChildRunID || mysqlFamilyParentID(row) != parent.ID ||
		row.QuotaProjectID == nil || *row.QuotaProjectID != l.proof.ProjectID ||
		row.QuotaBucket == nil || *row.QuotaBucket != runAdmissionBucketKey(root) || child.ConcurrencyExempt != root.ConcurrencyExempt ||
		child.ExecutionContext.RunID != child.ID || child.ExecutionContext.ParentNodeID != node.NodeID ||
		child.WorkflowID != workflowID || child.WorkflowSnapshot.ID != workflowID || !mysqlChildWorkspaceMatches(root, parent, child) {
		return runstore.ErrRunChildConflict
	}
	var receipt mysqlNativeFamilyAttempt
	if err := mysqlNativeFamilyReadLock(tx).Where("child_run_id = ?", child.ID).Take(&receipt).Error; err != nil {
		return mysqlChildIdentityError(err)
	}
	if receipt.ParentRunID != parent.ID || receipt.ParentNodeID != node.NodeID || receipt.Attempt <= 0 || receipt.Attempt > node.Attempt ||
		receipt.ProjectID != l.proof.ProjectID || receipt.WorkflowID != workflowID || receipt.WorkspaceRunID != root.ID ||
		receipt.CreatedAt.IsZero() || !child.CreatedAt.Equal(receipt.CreatedAt) ||
		receipt.VerifiedStageSHA256 != l.proof.VerifiedStageSHA256 || receipt.RunReadbackSHA256 != l.proof.RunReadbackSHA256 ||
		receipt.ChildRunID != child.ID || receipt.ChildRunID != runstore.NativeRunnerChildRunID(parent.ID, node.NodeID, receipt.Attempt) {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func validMySQLChildProposal(run domain.Run) bool {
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

func mysqlChildWorkspaceMatches(rootRun, parent, child domain.Run) bool {
	root, scope := rootRun.ExecutionContext, child.ExecutionContext
	return scope.ParentRunID == parent.ID && scope.WorkspaceRunID == rootRun.ID && scope.ProjectID == root.ProjectID &&
		scope.ResponsibleUserID == root.ResponsibleUserID && scope.ExecutionRunnerID == root.ExecutionRunnerID &&
		scope.TraceID == root.TraceID && scope.ExecutionMode == root.ExecutionMode && scope.ExecutionPool == root.ExecutionPool &&
		scope.ExecutionPinned == root.ExecutionPinned && scope.RunnerWorkspaceLayout == root.RunnerWorkspaceLayout &&
		scope.Purpose == root.Purpose && scope.IssueID == root.IssueID && scope.IssueNumber == root.IssueNumber && scope.TaskID == root.TaskID &&
		scope.SharedScheduleID == root.SharedScheduleID && scope.SharedScheduleVersion == root.SharedScheduleVersion &&
		scope.ScheduleJobID == root.ScheduleJobID && scope.EvolutionReplayID == root.EvolutionReplayID &&
		child.WorkflowSnapshot.SandboxProfileID == rootRun.WorkflowSnapshot.SandboxProfileID &&
		reflect.DeepEqual(child.WorkflowSnapshot.SandboxSnapshot, rootRun.WorkflowSnapshot.SandboxSnapshot) &&
		slices.Equal(child.RepositoryContexts(), rootRun.RepositoryContexts())
}

func mysqlChildIdentityError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return runstore.ErrRunChildConflict
	}
	return err
}

// The Worker can read catalog and publication records. A shared row lock
// prevents concurrent edits without granting it mutations on those tables.
func mysqlNativeFamilyReadLock(tx *gorm.DB) *gorm.DB {
	return tx.Clauses(clause.Locking{Strength: "SHARE"})
}
