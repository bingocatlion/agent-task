package repo

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"gorm.io/gorm"
)

func (r *CatalogRepo) loadGenericTemplate(id string) (GenericTemplate, bool) {
	template, found, _ := readGenericTemplate(r.DB, id)
	return template, found
}

func readGenericTemplate(db *gorm.DB, id string) (GenericTemplate, bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return GenericTemplate{}, false, nil
	}
	var row genericTemplateRow
	err := db.Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return GenericTemplate{}, false, nil
	}
	if err != nil {
		return GenericTemplate{}, false, err
	}
	template, err := decodeGenericTemplate(row.Payload)
	return template, err == nil, err
}

func decodeGenericTemplate(raw []byte) (GenericTemplate, error) {
	var template GenericTemplate
	if err := json.Unmarshal(raw, &template); err != nil {
		return GenericTemplate{}, err
	}
	if strings.TrimSpace(template.Workflow.ID) == "" {
		return GenericTemplate{}, errors.New("generic template missing workflow id")
	}
	template.Workflow = workflowstore.NormalizeGeneric(template.Workflow)
	return template, nil
}

func (r *CatalogRepo) putGenericTemplate(template GenericTemplate) error {
	id := strings.TrimSpace(template.Workflow.ID)
	if id == "" {
		return errors.New("generic template workflow id is required")
	}
	template.Workflow.ID = id
	template.Workflow = workflowstore.NormalizeGeneric(template.Workflow)
	if err := r.validateWorkflowNotifications(template.Workflow); err != nil {
		return err
	}
	now := time.Now().UTC()
	if template.Workflow.UpdatedAt.IsZero() {
		template.Workflow.UpdatedAt = now
	}
	name := strings.TrimSpace(template.Workflow.Name)
	if name == "" {
		name = id
	}
	return upsert(r.DB, "generic_templates", map[string]any{
		"id":         id,
		"name":       name,
		"payload":    mustJSON(template),
		"updated_at": timePtr(template.Workflow.UpdatedAt),
	})
}

// PutGenericTemplate replaces a stored generic template. Callers must already
// have checked platform-admin authorization.
func (r *CatalogRepo) PutGenericTemplate(template GenericTemplate) error {
	return r.putGenericTemplate(template)
}

func (r *CatalogRepo) lockGenericTemplate(id string) (GenericTemplate, error) {
	var row genericTemplateRow
	err := r.locking(r.DB).Where("id = ?", strings.TrimSpace(id)).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return GenericTemplate{}, errors.New("generic template not found")
	}
	if err != nil {
		return GenericTemplate{}, err
	}
	return decodeGenericTemplate(row.Payload)
}

// UpdateGenericWorkflow writes the workflow half of a stored template and
// leaves the bundled roles, rules and skills untouched.
func (r *CatalogRepo) UpdateGenericWorkflow(workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.saveGenericWorkflow(workflow, false)
}

func (r *CatalogRepo) restoreGenericWorkflow(workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.saveGenericWorkflow(workflow, true)
}

func (r *CatalogRepo) saveGenericWorkflow(workflow domain.WorkflowDefinition, restoring bool) (domain.WorkflowDefinition, error) {
	var saved domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		template, err := tx.lockGenericTemplate(workflow.ID)
		if err != nil {
			return err
		}
		if restoring {
			workflow.Revision = template.Workflow.Revision
			workflow.Version = max(workflow.Version, template.Workflow.Version)
		}
		saved, err = tx.writeGenericWorkflow(template, workflow)
		return err
	})
	return saved, err
}

func (r *CatalogRepo) writeGenericWorkflow(template GenericTemplate, workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	if err := workflowstore.ValidateDefinition(workflow); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	old := template.Workflow
	if workflow.Revision != old.Revision {
		return domain.WorkflowDefinition{}, workflowstore.RevisionConflict(old.Revision)
	}
	workflow.Revision = old.Revision + 1
	now := time.Now().UTC()
	workflow = workflowstore.NormalizeGeneric(workflow)
	if workflow.Version == 0 {
		workflow.Version = template.Workflow.Version
	}
	if workflow.Version == 0 {
		workflow.Version = 1
	}
	if workflow.Status == "" {
		workflow.Status = template.Workflow.Status
	}
	if workflow.CreatedAt.IsZero() {
		workflow.CreatedAt = template.Workflow.CreatedAt
	}
	if len(workflow.Requirements) == 0 {
		workflow.Requirements = template.Workflow.Requirements
	}
	if workflow.AutoSelectSandbox {
		workflow.SandboxProfileID = ""
	} else if strings.TrimSpace(workflow.SandboxProfileID) == "" {
		workflow.SandboxProfileID = template.Workflow.SandboxProfileID
	}
	workflow.UpdatedAt = now
	if workflowstore.SameContent(workflow, old) {
		return old, nil
	}
	workflow.PublishedRevision = workflowstore.PublishedRevision(old)
	template.Workflow = workflow
	if err := r.snapshotRevision("workflow", old.ID, old.Name, old.Version, old.Revision, old); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if err := r.putGenericTemplate(template); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	return workflow, nil
}

// UpdateGenericAgent replaces one bundled role on a stored template. The
// workflow graph, rules and skills stay untouched, and nothing is written
// into the project agents table.
func (r *CatalogRepo) UpdateGenericAgent(workflowID string, agent domain.AgentDefinition) (domain.AgentDefinition, error) {
	var saved domain.AgentDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		template, err := tx.lockGenericTemplate(workflowID)
		if err != nil {
			return err
		}
		saved, err = tx.writeGenericAgent(template, agent)
		return err
	})
	return saved, err
}

func (r *CatalogRepo) writeGenericAgent(template GenericTemplate, agent domain.AgentDefinition) (domain.AgentDefinition, error) {
	template, agent, err := workflowstore.EditGenericAgent(template, agent, time.Now())
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	if err := r.putGenericTemplate(template); err != nil {
		return domain.AgentDefinition{}, err
	}
	return agent, nil
}

// PublishGenericWorkflow publishes only when the stored template has changed.
func (r *CatalogRepo) PublishGenericWorkflow(id string) (domain.WorkflowDefinition, error) {
	var published domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		template, err := tx.lockGenericTemplate(id)
		if err != nil {
			return err
		}
		if workflowNeedsPublish(template.Workflow) {
			template.Workflow.Version = workflowstore.NextVersion(template.Workflow)
			template.Workflow.Status = "published"
			template.Workflow.Revision++
			template.Workflow.PublishedRevision = template.Workflow.Revision
			template.Workflow.UpdatedAt = time.Now().UTC()
			if err := tx.putGenericTemplate(template); err != nil {
				return err
			}
		}
		published = template.Workflow
		return nil
	})
	return published, err
}

// GenericTemplates returns every stored generic LOOP.
func (r *CatalogRepo) GenericTemplates() []GenericTemplate {
	var rows []genericTemplateRow
	if err := r.DB.Order("id ASC").Find(&rows).Error; err != nil {
		return nil
	}
	out := make([]GenericTemplate, 0, len(rows))
	for _, row := range rows {
		template, err := decodeGenericTemplate(row.Payload)
		if err != nil {
			continue
		}
		out = append(out, template)
	}
	return out
}

// GenericTemplateByWorkflow resolves a generic template by workflow id.
func (r *CatalogRepo) GenericTemplateByWorkflow(id string) (GenericTemplate, bool) {
	return r.loadGenericTemplate(id)
}

// GenericWorkflowByID resolves a generic workflow definition by id.
func (r *CatalogRepo) GenericWorkflowByID(id string) (domain.WorkflowDefinition, bool) {
	template, ok := r.GenericTemplateByWorkflow(id)
	if !ok {
		return domain.WorkflowDefinition{}, false
	}
	return template.Workflow, true
}

// GenericAgentByID resolves a template role by id across stored templates.
func (r *CatalogRepo) GenericAgentByID(id string) (domain.AgentDefinition, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.AgentDefinition{}, false
	}
	for _, template := range r.GenericTemplates() {
		for _, agent := range template.Agents {
			if agent.ID == id {
				return agent, true
			}
		}
	}
	return domain.AgentDefinition{}, false
}

// AgentShadowsTemplateOutside reports whether a stored role only binds inside
// its own project because it reuses a template role id: workflows in any other
// project (including the generic template itself) run the built-in role.
func (r *CatalogRepo) AgentShadowsTemplateOutside(agent domain.AgentDefinition, workflowProjectID string) bool {
	if strings.TrimSpace(agent.ProjectID) == "" || agent.Shared || agent.ProjectID == workflowProjectID {
		return false
	}
	_, inTemplate := r.GenericAgentByID(agent.ID)
	return inTemplate
}

// WorkflowNamesUsingAgent lists the LOOPs whose nodes resolve to this stored
// role at run time.
func (r *CatalogRepo) WorkflowNamesUsingAgent(agent domain.AgentDefinition) []string {
	var names []string
	for _, workflow := range r.Workflows() {
		if r.AgentShadowsTemplateOutside(agent, workflow.ProjectID) {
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

// GenericRuleByID resolves a template rule by id across stored templates.
func (r *CatalogRepo) GenericRuleByID(id string) (domain.RuleDefinition, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.RuleDefinition{}, false
	}
	for _, template := range r.GenericTemplates() {
		for _, rule := range template.Rules {
			if rule.ID == id {
				return rule, true
			}
		}
	}
	return domain.RuleDefinition{}, false
}

// GenericSkillByID resolves a template skill by id across stored templates.
func (r *CatalogRepo) GenericSkillByID(id string) (domain.SkillDefinition, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.SkillDefinition{}, false
	}
	for _, template := range r.GenericTemplates() {
		for _, skill := range template.Skills {
			if skill.ID == id {
				return skill, true
			}
		}
	}
	return domain.SkillDefinition{}, false
}

// GenericWorkflows returns every generic workflow definition from the store.
func (r *CatalogRepo) GenericWorkflows() []domain.WorkflowDefinition {
	templates := r.GenericTemplates()
	out := make([]domain.WorkflowDefinition, 0, len(templates))
	for _, template := range templates {
		out = append(out, template.Workflow)
	}
	return out
}
