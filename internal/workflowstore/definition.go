// SPDX-License-Identifier: GPL-3.0-only

package workflowstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

const DefaultSandboxProfileID = domain.PlatformDefaultSandboxID

// GenericTemplate is the import and storage bundle for a platform workflow.
// The seed versions keep historical template data readable.
type GenericTemplate struct {
	Workflow               domain.WorkflowDefinition
	Agents                 []domain.AgentDefinition
	Rules                  []domain.RuleDefinition
	Skills                 []domain.SkillDefinition
	VerdictGateSeedVersion int
	PlaybookSeedVersion    int
}

func NormalizeDefinition(workflow domain.WorkflowDefinition) domain.WorkflowDefinition {
	if workflow.Edges == nil {
		workflow.Edges = []domain.WorkflowEdge{}
	}
	if workflow.AutoSelectSandbox {
		workflow.SandboxProfileID = ""
	} else if strings.TrimSpace(workflow.SandboxProfileID) == "" {
		workflow.SandboxProfileID = DefaultSandboxProfileID
	}
	workflow.Nodes = slices.Clone(workflow.Nodes)
	for index := range workflow.Nodes {
		node := &workflow.Nodes[index]
		if node.Type == "command" {
			node.Type = "script"
			if strings.TrimSpace(node.Script) == "" {
				node.Script = node.Command
			}
		}
		if node.Type == "script" {
			if strings.TrimSpace(node.ScriptLanguage) == "" {
				node.ScriptLanguage = "shell"
			}
			node.Command = ""
		}
	}
	return workflow
}

func NormalizeGeneric(workflow domain.WorkflowDefinition) domain.WorkflowDefinition {
	workflow.Generic, workflow.Shared, workflow.ProjectID = true, false, ""
	return workflow
}

func EditGenericAgent(template GenericTemplate, agent domain.AgentDefinition, now time.Time) (GenericTemplate, domain.AgentDefinition, error) {
	id := strings.TrimSpace(agent.ID)
	if id == "" {
		return GenericTemplate{}, domain.AgentDefinition{}, errors.New("agent id is required")
	}
	index := slices.IndexFunc(template.Agents, func(existing domain.AgentDefinition) bool { return existing.ID == id })
	if index < 0 {
		return GenericTemplate{}, domain.AgentDefinition{}, fmt.Errorf("角色 %q 不属于该通用模板", id)
	}
	existing := template.Agents[index]
	if agent.Version != 0 && agent.Version != existing.Version {
		return GenericTemplate{}, domain.AgentDefinition{}, fmt.Errorf("角色 %q 版本冲突：当前版本已是 %d，请刷新后重改", id, existing.Version)
	}
	agent.ID, agent.ProjectID, agent.Shared = id, "", false
	agent.Version = existing.Version + 1
	if agent.UpdatedAt.IsZero() {
		agent.UpdatedAt = now.UTC()
	}
	template.Agents = slices.Clone(template.Agents)
	template.Agents[index] = agent
	return template, agent, nil
}

func SameContent(a, b domain.WorkflowDefinition) bool {
	encode := func(w domain.WorkflowDefinition) ([]byte, error) {
		w.Revision, w.PublishedRevision = 0, 0
		w.CreatedAt, w.UpdatedAt = time.Time{}, time.Time{}
		return json.Marshal(w)
	}
	left, leftErr := encode(a)
	right, rightErr := encode(b)
	return leftErr == nil && rightErr == nil && bytes.Equal(left, right)
}

// SameRevision compares the stored definition including release history metadata.
func SameRevision(a, b domain.WorkflowDefinition) bool {
	return a.Revision == b.Revision && a.PublishedRevision == b.PublishedRevision &&
		a.CreatedAt.Equal(b.CreatedAt) && a.UpdatedAt.Equal(b.UpdatedAt) && SameContent(a, b)
}

func PublishedRevision(v domain.WorkflowDefinition) int {
	if v.PublishedRevision == 0 && v.Status == "published" {
		return v.Revision
	}
	return v.PublishedRevision
}

func NeedsPublish(v domain.WorkflowDefinition) bool {
	return v.Status != "published" || PublishedRevision(v) != v.Revision
}

func NextVersion(v domain.WorkflowDefinition) int {
	if v.Version < 1 || PublishedRevision(v) == 0 {
		return 1
	}
	return v.Version + 1
}

func RevisionConflict(current int) error {
	return apperr.Newf(apperr.Conflict, "workflow revision conflict: current revision is %d", current)
}

func ValidateDefinition(workflow domain.WorkflowDefinition) error {
	if err := domain.ValidateWorkflowPreparation(workflow); err != nil {
		return err
	}
	if err := domain.ValidateWorkflowKnowledge(workflow); err != nil {
		return err
	}
	return domain.ValidateWorkflowMetricStages(workflow)
}

// ValidateNotifications owns workflow-level binding rules. The caller uses
// its configured notification catalog to validate the referenced project bots.
func ValidateNotifications(w domain.WorkflowDefinition, checkBindings func(string, []domain.NotificationBinding) error) error {
	if len(w.Notifications) > 1 {
		return errors.New("每个 LOOP 只配置一个通知 Bot")
	}
	runBots := map[string]bool{}
	check := func(bindings []domain.NotificationBinding) error {
		if w.ProjectID == "" || w.Shared || w.Generic {
			return errors.New("通知绑定只能保存在本项目流程中，请先复制共享模板")
		}
		if checkBindings == nil {
			return errors.New("workflow notification catalog is not configured")
		}
		return checkBindings(w.ProjectID, bindings)
	}
	if len(w.Notifications) > 0 {
		if err := check(w.Notifications); err != nil {
			return err
		}
		for _, binding := range w.Notifications {
			if binding.Scope != "run" || len(binding.Events) != 1 || binding.Events[0] != "succeeded" {
				return errors.New("LOOP 通知只支持整个 LOOP 完成")
			}
			runBots[binding.BotID] = true
		}
	}
	for _, node := range w.Nodes {
		if len(node.Notifications) == 0 {
			continue
		}
		if node.Type != "agent" {
			return errors.New("只有 Agent 节点可以配置通知")
		}
		if err := check(node.Notifications); err != nil {
			return err
		}
		for _, binding := range node.Notifications {
			if binding.Scope == "run" {
				if runBots[binding.BotID] {
					return errors.New("同一 Bot 的流程范围通知只能配置一次")
				}
				runBots[binding.BotID] = true
			}
		}
	}
	return nil
}

// NamesUsingAgent lists the workflows that resolve to this stored role.
func NamesUsingAgent(workflows Reader, agent domain.AgentDefinition) []string {
	// A private project role can shadow a platform template role only in its
	// own project. Outside that project the built-in role is still used.
	privateTemplateShadow := false
	if templates, ok := workflows.(BundleReader); ok && strings.TrimSpace(agent.ProjectID) != "" && !agent.Shared {
		for _, template := range templates.GenericTemplates() {
			for _, role := range template.Agents {
				if role.ID == agent.ID {
					privateTemplateShadow = true
					break
				}
			}
			if privateTemplateShadow {
				break
			}
		}
	}
	var names []string
	for _, workflow := range workflows.Workflows() {
		if privateTemplateShadow && agent.ProjectID != workflow.ProjectID {
			continue
		}
		for _, node := range workflow.Nodes {
			if strings.TrimSpace(node.AgentID) == agent.ID {
				names = append(names, workflow.Name)
				break
			}
		}
	}
	return names
}
