// SPDX-License-Identifier: GPL-3.0-only

package runstore

import "context"

// WorkflowRunReader reads live workflow references without loading run graphs.
type WorkflowRunReader interface {
	ActiveWorkflowRunCount(ctx context.Context, workflowID string) (int, error)
}
