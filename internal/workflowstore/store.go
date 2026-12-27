// SPDX-License-Identifier: GPL-3.0-only

// Package workflowstore defines the execution catalog's workflow contract.
package workflowstore

import (
	"context"

	"agentflow/internal/domain"
)

type Reader interface {
	// Workflows lists project workflows by update time, followed by generic templates.
	// Workflow resolves a reserved template ID before looking for a project workflow.
	Workflows() []domain.WorkflowDefinition
	Workflow(id string) (domain.WorkflowDefinition, bool)
	GenericWorkflowByID(id string) (domain.WorkflowDefinition, bool)
}

// ContextReader distinguishes an incomplete catalog from a confirmed absence
// when a workflow or report is used as execution evidence.
type ContextReader interface {
	WorkflowContext(context.Context, string) (domain.WorkflowDefinition, bool, error)
	WorkflowsContext(context.Context) ([]domain.WorkflowDefinition, error)
}

type Templates interface {
	GenericTemplateByWorkflow(id string) (GenericTemplate, bool)
	UpdateGenericAgent(workflowID string, agent domain.AgentDefinition) (domain.AgentDefinition, error)
}

type BundleReader interface {
	GenericTemplateByWorkflow(id string) (GenericTemplate, bool)
	GenericTemplates() []GenericTemplate
}

// SnapshotStore binds history and release operations to the workflow
// definition the caller authorized. Stores check its scope and revision at
// the authoritative read or conditional write.
type SnapshotStore interface {
	WorkflowRevisionsForSnapshot(workflow domain.WorkflowDefinition) ([]domain.DefinitionRevision, error)
	WorkflowRevisionForSnapshot(workflow domain.WorkflowDefinition, revisionID string) (domain.DefinitionRevision, bool, error)
	RestoreWorkflowRevisionForSnapshot(workflow domain.WorkflowDefinition, revisionID string) (domain.WorkflowDefinition, error)
	PublishWorkflowForSnapshot(workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error)
}

// CheckSnapshot rejects a workflow whose identity, authorization scope, or
// revision no longer matches the definition used for authorization.
func CheckSnapshot(expected *domain.WorkflowDefinition, current domain.WorkflowDefinition) error {
	if expected != nil && (expected.ID != current.ID || expected.ProjectID != current.ProjectID ||
		expected.Generic != current.Generic || expected.Shared != current.Shared || expected.Revision != current.Revision) {
		return RevisionConflict(current.Revision)
	}
	return nil
}

// SnapshotDeleter removes only the definition the caller authorized.
type SnapshotDeleter interface {
	DeleteWorkflowForSnapshot(ctx context.Context, workflow domain.WorkflowDefinition) error
}

type Store interface {
	Reader

	// SaveWorkflow checks the expected revision while saving the previous
	// definition and the new one atomically. A stale editor cannot recreate
	// a deleted workflow.
	SaveWorkflow(workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error)
	UpdateGenericWorkflow(workflow domain.WorkflowDefinition) (domain.WorkflowDefinition, error)
	DeleteWorkflow(id string) error

	// Publishing the same saved revision again returns the same release.
	PublishWorkflow(id string) (domain.WorkflowDefinition, error)
	PublishGenericWorkflow(id string) (domain.WorkflowDefinition, error)

	WorkflowRevisions(workflowID string) []domain.DefinitionRevision
	WorkflowRevision(workflowID, revisionID string) (domain.DefinitionRevision, bool)
	RestoreWorkflowRevision(revisionID string) (domain.WorkflowDefinition, error)
}

// EvaluationWorkflows resolves the same catalog as Reader and compares the
// destination scope, sharing, revision and existence before an evaluation write.
type EvaluationWorkflows interface {
	ReadWorkflowForEvaluation(id string) (domain.WorkflowDefinition, bool, error)
	SaveWorkflowForEvaluation(workflow, previous domain.WorkflowDefinition) (domain.WorkflowDefinition, error)
}
