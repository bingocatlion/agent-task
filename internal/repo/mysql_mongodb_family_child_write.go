// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"reflect"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

// PutRun persists a leased native child through the isolated v6 adapter.
// A child must remain attached to the same verified family through commit.
func (l *MySQLNativeFamilyChildLifecycle) PutRun(run domain.Run) error {
	return l.writeChildRun(run, run.Revision)
}

func (l *MySQLNativeFamilyChildLifecycle) PutRunAtRevision(run domain.Run, revision int) error {
	return l.writeChildRun(run, revision)
}

func (l *MySQLNativeFamilyChildLifecycle) writeChildRun(run domain.Run, revision int) error {
	if strings.TrimSpace(run.OwnerInstanceID) == "" || run.Generation <= 0 {
		return runstore.ErrRunLeaseLost
	}
	if !strings.HasPrefix(run.ID, runstore.NativeRunnerChildRunPrefix) ||
		run.Status != "running" && run.Status != "waiting" && !domain.TerminalRunStatus(run.Status) {
		return runstore.ErrRunChildConflict
	}
	ctx := context.Background()
	return RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			lineage, err := l.lockFamilyLineage(ctx, tx, run.ID, run.OwnerInstanceID, run.Generation)
			if err != nil {
				return err
			}
			if len(lineage) < 2 {
				return runstore.ErrRunChildConflict
			}
			current := lineage[len(lineage)-1]
			if revision != current.Revision || run.Revision != current.Revision {
				return runstore.ErrRunDecisionStale
			}
			parent := lineage[len(lineage)-2]
			if run.Kind != current.Kind || run.WorkflowID != current.WorkflowID || !run.CreatedAt.Equal(current.CreatedAt) ||
				!run.WorkspaceCleanedAt.Equal(current.WorkspaceCleanedAt) ||
				run.ExecutionContext.RunID != current.ID || run.ExecutionContext.ParentNodeID != current.ExecutionContext.ParentNodeID ||
				!reflect.DeepEqual(run.WorkflowSnapshot, current.WorkflowSnapshot) ||
				!mysqlChildWorkspaceMatches(lineage[0], parent, run) {
				return runstore.ErrRunChildConflict
			}
			if err := l.runs.loadRunNodesFrom(tx, &current); err != nil {
				return err
			}
			if len(run.Nodes) != len(current.Nodes) {
				return runstore.ErrRunChildConflict
			}
			for id, node := range current.Nodes {
				next := run.Nodes[id]
				if node == nil || next == nil || next.NodeID != id || next.Attempt < node.Attempt || next.ChildRunID != node.ChildRunID {
					return runstore.ErrRunChildConflict
				}
			}
			row, err := l.runs.takeOwnedRun(tx, run.ID, run.OwnerInstanceID, run.Generation)
			if err != nil {
				return err
			}
			next := run
			next.Revision++
			next.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
			if err := l.runs.prepareRunAdmission(tx, &next, row, true, ""); err != nil {
				return err
			}
			return l.runs.persistRun(tx, next, row, domain.Task{})
		}, l.runs.admissionTxOptions()...)
	})
}
