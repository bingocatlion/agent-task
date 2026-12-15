// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/runeval"
	"agentflow/internal/workflowstore"
)

var (
	errEvalWorkflowMissing    = errors.New("评测对应的 LOOP 不存在")
	errEvalWorkflowOutOfScope = errors.New("评测对应的 LOOP 不在当前项目范围内")
)

func (h *runsHandlers) evaluationAgents() (assetstore.EvaluationAgents, error) {
	var selected any = h.assetCatalog
	if selected == nil && h.repo != nil && !h.fixedExecution {
		selected = h.repo.CatalogRepo
	}
	store, ok := selected.(assetstore.EvaluationAgents)
	if !ok {
		return nil, errEvalStoreUnavailable
	}
	return store, nil
}

func (h *runsHandlers) evaluationWorkflows() (workflowstore.EvaluationWorkflows, error) {
	store, ok := h.workflowCatalog().(workflowstore.EvaluationWorkflows)
	if !ok {
		return nil, errEvalStoreUnavailable
	}
	return store, nil
}

func (h *runsHandlers) evaluationFacts(run domain.Run) (domain.RunEvalFacts, error) {
	store, err := h.evaluationAgents()
	if err != nil {
		return domain.RunEvalFacts{}, err
	}
	var readErr error
	catalog := runeval.BuildCatalog(run, func(id string) (domain.AgentDefinition, bool) {
		if readErr != nil {
			return domain.AgentDefinition{}, false
		}
		agent, found, err := store.ReadAgentForEvaluation(id)
		readErr = err
		return agent, found && err == nil && evaluationAssetVisible(run.ExecutionContext.ProjectID, agent.ProjectID, agent.Shared)
	})
	if readErr != nil {
		return domain.RunEvalFacts{}, readErr
	}
	return runeval.BuildFacts(run, catalog), nil
}

func evaluationAssetVisible(project, assetProject string, shared bool) bool {
	return assetProject == "" || assetProject == project || shared
}

type evaluationWorkflowEdit struct {
	definition domain.WorkflowDefinition
	previous   domain.WorkflowDefinition
	cloned     bool
}

type evaluationAgentEdit struct {
	definition domain.AgentDefinition
	previous   domain.AgentDefinition
	sourceID   string
}

func prepareEvaluationWorkflow(store workflowstore.EvaluationWorkflows, run domain.Run, projectID, id string, allowPlatform bool) (evaluationWorkflowEdit, error) {
	var edit evaluationWorkflowEdit
	id = firstNonEmpty(id, run.WorkflowID)
	wf, found, err := store.ReadWorkflowForEvaluation(id)
	if err != nil {
		return edit, err
	}
	if !found && id != run.WorkflowID {
		wf, found, err = store.ReadWorkflowForEvaluation(run.WorkflowID)
		if err != nil {
			return edit, err
		}
	}
	if !found {
		wf = run.WorkflowSnapshot
		if wf.ID == "" {
			return edit, errEvalWorkflowMissing
		}
		wf.Revision = 0
	}
	if !wf.Generic && !evaluationAssetVisible(projectID, wf.ProjectID, wf.Shared) {
		return edit, errEvalWorkflowOutOfScope
	}
	if found {
		edit.previous = wf
	}
	if strings.TrimSpace(wf.Name) == "" {
		wf.Name = firstNonEmpty(wf.ID, "workflow")
	}
	if !wf.Generic && !wf.Shared && (wf.ProjectID != "" && wf.ProjectID == projectID || wf.ProjectID == "" && allowPlatform) {
		edit.definition = wf
		return edit, nil
	}
	if projectID == "" && !allowPlatform {
		return evaluationWorkflowEdit{}, errors.New("没有可写的评测目标项目")
	}
	cloneID := runeval.CloneID(wf.ID, firstNonEmpty(projectID, "copy"))
	existing, exists, err := store.ReadWorkflowForEvaluation(cloneID)
	if err != nil {
		return evaluationWorkflowEdit{}, err
	}
	if exists {
		if existing.ProjectID != projectID || existing.Shared || existing.Generic {
			return evaluationWorkflowEdit{}, errors.New("评测 LOOP 副本的项目或共享状态已变更")
		}
		return evaluationWorkflowEdit{definition: existing, previous: existing, cloned: true}, nil
	}
	wf.ID, wf.ProjectID = cloneID, projectID
	wf.Name = strings.TrimSpace(wf.Name) + "（评测副本）"
	wf.Generic, wf.Shared = false, false
	wf.Status, wf.Version, wf.Revision, wf.PublishedRevision = "draft", 1, 0, 0
	wf.CreatedAt, wf.UpdatedAt = time.Time{}, time.Time{}
	return evaluationWorkflowEdit{definition: wf, cloned: true}, nil
}

func prepareEvaluationAgent(store assetstore.EvaluationAgents, run domain.Run, projectID, agentID, nodeID string, allowPlatform bool) (evaluationAgentEdit, error) {
	var edit evaluationAgentEdit
	agent, found, err := store.ReadAgentForEvaluation(agentID)
	if err != nil {
		return edit, err
	}
	if nodeAgent := agentIDFromRun(run, nodeID); !found && nodeAgent != "" && nodeAgent != agentID {
		agentID = nodeAgent
		agent, found, err = store.ReadAgentForEvaluation(agentID)
		if err != nil {
			return edit, err
		}
	}
	if !found || !evaluationAssetVisible(projectID, agent.ProjectID, agent.Shared) {
		return edit, fmt.Errorf("角色 %q 不存在", agentID)
	}
	if !agent.Shared && agent.ProjectID == projectID && (projectID != "" || allowPlatform) {
		return evaluationAgentEdit{definition: agent, previous: agent, sourceID: agentID}, nil
	}
	if projectID == "" && !allowPlatform {
		return edit, errors.New("没有可写的评测目标项目")
	}
	cloneID := runeval.CloneID(agent.ID, firstNonEmpty(projectID, "copy"))
	existing, exists, err := store.ReadAgentForEvaluation(cloneID)
	if err != nil {
		return edit, err
	}
	if exists {
		if existing.ProjectID != projectID || existing.Shared {
			return edit, errors.New("评测角色副本的项目或共享状态已变更")
		}
		return evaluationAgentEdit{definition: existing, previous: existing, sourceID: agentID}, nil
	}
	agent.ID, agent.ProjectID = cloneID, projectID
	agent.Name = strings.TrimSpace(agent.Name) + "（评测副本）"
	agent.Shared, agent.Version, agent.UpdatedAt = false, 1, time.Time{}
	return evaluationAgentEdit{definition: agent, sourceID: agentID}, nil
}

// prepareEvaluationAgentBinding reads the destination before writing the role.
// A legacy run with no remaining LOOP can still edit its role. Storage errors
// and an out-of-scope current LOOP must fail before creating any copy.
func prepareEvaluationAgentBinding(store workflowstore.EvaluationWorkflows, run domain.Run, projectID string, edit evaluationAgentEdit, allowPlatform bool) (*evaluationWorkflowEdit, error) {
	wf, err := prepareEvaluationWorkflow(store, run, projectID, run.WorkflowID, allowPlatform)
	if errors.Is(err, errEvalWorkflowMissing) && run.WorkflowSnapshot.ID == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	wf.definition.Nodes = slices.Clone(wf.definition.Nodes)
	changed := false
	for i := range wf.definition.Nodes {
		if wf.definition.Nodes[i].AgentID == edit.sourceID {
			wf.definition.Nodes[i].AgentID = edit.definition.ID
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	return &wf, nil
}

func (h *runsHandlers) applyOneRecommendation(run domain.Run, projectID string, rec domain.RunEvalRecommendation) (domain.RunEvalRecommendation, error) {
	return h.applyAuthorizedRecommendation(run, projectID, !h.authRequired(), rec)
}

func (h *runsHandlers) applyAuthorizedRecommendation(run domain.Run, projectID string, allowPlatform bool, rec domain.RunEvalRecommendation) (domain.RunEvalRecommendation, error) {
	action := domain.NormalizeRunEvalAction(rec.Target, rec.Action)
	switch {
	case strings.HasPrefix(action, "workflow."):
		store, err := h.evaluationWorkflows()
		if err != nil {
			return rec, err
		}
		edit, err := prepareEvaluationWorkflow(store, run, projectID, strings.TrimSpace(rec.TargetID), allowPlatform)
		if err != nil {
			return rec, err
		}
		edit.definition.Nodes = slices.Clone(edit.definition.Nodes)
		if err := runeval.ApplyRecommendation(rec, &edit.definition, nil); err != nil {
			return rec, err
		}
		saved, err := store.SaveWorkflowForEvaluation(edit.definition, edit.previous)
		if err != nil {
			return rec, err
		}
		rec.AppliedTargetID = saved.ID
		return rec, nil
	case strings.HasPrefix(action, "agent."):
		store, err := h.evaluationAgents()
		if err != nil {
			return rec, err
		}
		edit, err := prepareEvaluationAgent(store, run, projectID, strings.TrimSpace(rec.TargetID), rec.NodeID, allowPlatform)
		if err != nil {
			return rec, err
		}
		edit.definition.Verification = slices.Clone(edit.definition.Verification)
		if err := runeval.ApplyRecommendation(rec, nil, &edit.definition); err != nil {
			return rec, err
		}
		edit.definition.Version = max(1, edit.definition.Version+1)
		if err := h.saveEvaluationAgent(store, run, projectID, edit, allowPlatform); err != nil {
			return rec, err
		}
		rec.AppliedTargetID = edit.definition.ID
		return rec, nil
	default:
		return rec, errors.New("unsupported action")
	}
}

func (h *runsHandlers) saveEvaluationAgent(store assetstore.EvaluationAgents, run domain.Run, projectID string, edit evaluationAgentEdit, allowPlatform bool) error {
	var workflows workflowstore.EvaluationWorkflows
	var binding *evaluationWorkflowEdit
	if edit.definition.ID != edit.sourceID {
		var err error
		workflows, err = h.evaluationWorkflows()
		if err != nil {
			return err
		}
		binding, err = prepareEvaluationAgentBinding(workflows, run, projectID, edit, allowPlatform)
		if err != nil {
			return err
		}
	}
	if err := store.SaveAgentForEvaluation(edit.definition, edit.previous); err != nil {
		return err
	}
	if binding != nil {
		_, err := workflows.SaveWorkflowForEvaluation(binding.definition, binding.previous)
		return err
	}
	return nil
}

func (h *runsHandlers) ensureProjectWorkflow(run domain.Run, projectID, workflowID string) (domain.WorkflowDefinition, error) {
	store, err := h.evaluationWorkflows()
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	edit, err := prepareEvaluationWorkflow(store, run, projectID, workflowID, !h.authRequired())
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if edit.cloned && edit.previous.ID == "" {
		return store.SaveWorkflowForEvaluation(edit.definition, edit.previous)
	}
	return edit.definition, nil
}

func (h *runsHandlers) ensureProjectAgent(run domain.Run, projectID, agentID string) (domain.AgentDefinition, error) {
	store, err := h.evaluationAgents()
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	edit, err := prepareEvaluationAgent(store, run, projectID, agentID, "", !h.authRequired())
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	if edit.previous.ID != "" {
		return edit.definition, nil
	}
	if err := h.saveEvaluationAgent(store, run, projectID, edit, !h.authRequired()); err != nil {
		return domain.AgentDefinition{}, err
	}
	saved, found, err := store.ReadAgentForEvaluation(edit.definition.ID)
	if err == nil && !found {
		err = assetstore.ErrChanged
	}
	return saved, err
}

func agentIDFromRun(run domain.Run, nodeID string) string {
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.ID == nodeID {
			return node.AgentID
		}
	}
	return ""
}
