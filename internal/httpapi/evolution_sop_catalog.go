// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"
)

var errEvolutionWorkflowUnavailable = &evoError{status: http.StatusServiceUnavailable, msg: "LOOP 目录暂不可用"}

func (h *evolutionHandlers) resolveSOPWorkflow(ctx context.Context, projectID, workflowID string, runs []domain.Run) (domain.WorkflowDefinition, bool, error) {
	var zero domain.WorkflowDefinition
	reader, available := h.workflowCatalog().(workflowstore.ContextReader)
	if !available {
		return zero, false, errEvolutionWorkflowUnavailable
	}
	workflow, found, err := reader.WorkflowContext(ctx, workflowID)
	if err != nil || found && workflow.ID != workflowID {
		return zero, false, errEvolutionWorkflowUnavailable
	}
	if found {
		if !sopWorkflowInScope(projectID, workflow) {
			return zero, false, nil
		}
		return workflow, true, nil
	}
	if runs == nil {
		runs, err = h.queryEvolutionWindowRuns(projectID, evoDefaultWindowDays, evoSOPWindowLimit)
		if err != nil {
			return zero, false, &evoError{status: http.StatusServiceUnavailable, msg: err.Error()}
		}
	}
	// A snapshot is usable only when the current catalog confirms the
	// workflow is absent. A moved, archived or unreadable workflow cannot
	// borrow authority from a historical Run.
	for _, run := range runs {
		wf := run.WorkflowSnapshot
		if run.WorkflowID == workflowID && wf.ID == workflowID && sopWorkflowInScope(projectID, wf) {
			return wf, true, nil
		}
	}
	return zero, false, nil
}

func (h *evolutionHandlers) sopWorkflowAndWindow(ctx context.Context, projectID, workflowID string) (domain.WorkflowDefinition, []domain.Run, bool, error) {
	runs, err := h.queryEvolutionWindowRuns(projectID, evoDefaultWindowDays, evoSOPWindowLimit)
	if err != nil {
		return domain.WorkflowDefinition{}, nil, false, &evoError{status: http.StatusServiceUnavailable, msg: err.Error()}
	}
	wf, found, err := h.resolveSOPWorkflow(ctx, projectID, workflowID, runs)
	return wf, runs, found, err
}

func (h *evolutionHandlers) projectSOPWorkflows(projectID string, runs []domain.Run) ([]domain.WorkflowDefinition, error) {
	reader, available := h.workflowCatalog().(workflowstore.ContextReader)
	if !available {
		return nil, errEvolutionWorkflowUnavailable
	}
	workflows, err := reader.WorkflowsContext(context.Background())
	if err != nil {
		return nil, errEvolutionWorkflowUnavailable
	}
	current := make(map[string]domain.WorkflowDefinition, len(workflows))
	added := make(map[string]bool)
	var out []domain.WorkflowDefinition
	add := func(wf domain.WorkflowDefinition) {
		if !added[wf.ID] && sopWorkflowInScope(projectID, wf) {
			out = append(out, wf)
			added[wf.ID] = true
		}
	}
	for _, wf := range workflows {
		current[wf.ID] = wf
		if wf.ProjectID == projectID {
			add(wf)
		}
	}
	for _, run := range runs {
		if wf, found := current[run.WorkflowID]; found {
			add(wf)
		} else if run.WorkflowSnapshot.ID == run.WorkflowID {
			add(run.WorkflowSnapshot)
		}
	}
	return out, nil
}

func sopWorkflowInScope(projectID string, wf domain.WorkflowDefinition) bool {
	return wf.ID != "" && wf.Status != "archived" && evaluationAssetVisible(projectID, wf.ProjectID, wf.Shared)
}
