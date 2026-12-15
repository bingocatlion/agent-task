// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrIssueDeleting           = errors.New("需求正在删除，请等待清理完成")
	ErrIssueDeletionConflict   = errors.New("需求已有不同删除参数的持久请求")
	ErrIssueDeletionUnverified = errors.New("关联运行或工作区的归属、状态或清理无法核实")
)

type DeletionStep struct {
	Done         bool
	CleanupRunID string
}

type ExecutionDeletion interface {
	IssueDeletionProjectID(ctx context.Context, issueID string) (string, error)
	IssueDeletionState(ctx context.Context, issue domain.Issue) (DeletionState, bool, error)
	DeleteIssueStep(ctx context.Context, issueID, projectID string, actor ClosureActor, force bool) (DeletionStep, error)
}
