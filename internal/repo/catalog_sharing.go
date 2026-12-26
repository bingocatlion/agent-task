package repo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"gorm.io/gorm"
)

// PutAgentWithSharing preserves the catalog save path: a shared agent shares
// its owned rules and skills before its definition is saved.
func (r *CatalogRepo) PutAgentWithSharing(v domain.AgentDefinition) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		if err := tx.PutAgent(v); err != nil {
			return err
		}
		if v.Shared {
			return tx.ShareAgentAssets(v)
		}
		return nil
	})
}

// ShareAgent shares a stored agent through the same boundary as catalog saves.
// Already-shared agents are reused without replaying their dependency writes.
func (r *CatalogRepo) ShareAgent(id string) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		v, _, err := lockedAsset[domain.AgentDefinition](tx, "agents", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("agent %q not found", id)
		}
		if err != nil || v.Shared {
			return err
		}
		v.Shared = true
		return tx.PutAgentWithSharing(v)
	})
}

// ShareAgentAssets is the existing catalog policy for direct agent bindings.
func (r *CatalogRepo) ShareAgentAssets(agent domain.AgentDefinition) error {
	return r.catalogWrite(func(tx *CatalogRepo) error { return tx.shareAgentAssets(agent) })
}

func (r *CatalogRepo) shareAgentAssets(agent domain.AgentDefinition) error {
	for _, id := range agent.Rules {
		item, _, err := lockedAsset[domain.RuleDefinition](r, "rules", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if item.Shared || (item.ProjectID != "" && item.ProjectID != agent.ProjectID) {
			continue
		}
		item.Shared = true
		if err := r.PutRule(item); err != nil {
			return fmt.Errorf("share rule %q: %w", id, err)
		}
	}
	for _, id := range agent.Skills {
		item, _, err := lockedAsset[domain.SkillDefinition](r, "skills", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if item.Shared || (item.ProjectID != "" && item.ProjectID != agent.ProjectID) {
			continue
		}
		item.Shared = true
		if err := r.PutSkill(item); err != nil {
			return fmt.Errorf("share skill %q: %w", id, err)
		}
	}
	return nil
}

// ShareSkill keeps the stored definition and file manifest intact when only
// its sharing state changes. Skill file contents remain in their own table.
func (r *CatalogRepo) ShareSkill(id string) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		v, _, err := lockedAsset[domain.SkillDefinition](tx, "skills", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("skill %q not found", id)
		}
		if err != nil || v.Shared {
			return err
		}
		v.Shared = true
		return tx.PutSkill(v)
	})
}

// ValidateWorkflowAgentScopes is shared by LOOP saves and sharing transitions.
func (r *CatalogRepo) ValidateWorkflowAgentScopes(_ context.Context, workflow domain.WorkflowDefinition) error {
	projectID := strings.TrimSpace(workflow.ProjectID)
	if projectID == "" {
		return nil
	}
	for _, node := range workflow.Nodes {
		if node.Type != "agent" {
			continue
		}
		agentID := strings.TrimSpace(node.AgentID)
		if agentID == "" || domain.IsPreviewBuildAgent(agentID) {
			continue
		}
		agent, ok := r.Agent(agentID)
		if !ok {
			return fmt.Errorf("角色 %q 不存在", agentID)
		}
		owner := strings.TrimSpace(agent.ProjectID)
		if owner == "" || (owner != projectID && !agent.Shared) {
			return fmt.Errorf("角色 %q 不属于当前项目且尚未共享", agent.Name)
		}
	}
	return nil
}

// ValidateWorkflowSharing checks the sandbox bound to a fixed LOOP. Automatic
// LOOPs resolve and validate a sandbox in the target project at run admission.
func (r *CatalogRepo) ValidateWorkflowSharing(v domain.WorkflowDefinition) error {
	return assetstore.ValidateWorkflowSandbox(context.Background(), v, r)
}

// ShareWorkflow applies LOOP sharing checks before the ordinary save path,
// including its existing notification and revision validation.
func (r *CatalogRepo) ShareWorkflow(id string) error {
	v, ok := r.Workflow(id)
	if !ok {
		return fmt.Errorf("workflow %q not found", id)
	}
	if v.Shared || v.Generic {
		return nil
	}
	v.Shared = true
	if err := r.ValidateWorkflowAgentScopes(context.Background(), v); err != nil {
		return err
	}
	if err := r.ValidateWorkflowSharing(v); err != nil {
		return err
	}
	_, err := r.SaveWorkflow(v)
	return err
}
