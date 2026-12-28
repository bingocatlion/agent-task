// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

var errCutoverFamilyWorkflow = errors.New("ScyllaDB family archive cannot bind a Run to its exact workflow revision")

type cutoverFamilyWorkflowReference struct {
	id string
	familyChildReference
}

type cutoverFamilyWorkflowKey struct {
	id                string
	version, revision int
	generic           bool
}

func familyWorkflowKey(wf domain.WorkflowDefinition) cutoverFamilyWorkflowKey {
	return cutoverFamilyWorkflowKey{id: wf.ID, version: wf.Version, revision: wf.Revision, generic: wf.Generic}
}

// MySQLFamilyWorkflowRevisions resolves each settled graph against the
// archived ScyllaDB directory, including revisions superseded by later edits.
// These definitions stay private. The verifier publishes their digest only.
func (archive MySQLScyllaCutoverFamilyArchive) MySQLFamilyWorkflowRevisions(planSHA256 string) ([]domain.WorkflowDefinition, error) {
	if err := archive.Verify(planSHA256); err != nil {
		return nil, err
	}
	native, inventory, err := archive.familyProjectionRows()
	if err != nil {
		return nil, err
	}
	runs := make(map[string]domain.Run, archive.Plan.RootRuns+archive.Plan.ChildRuns)
	required := make(map[cutoverFamilyWorkflowKey]bool)
	for _, row := range native[runFamilyTable] {
		if row.number("kind") != runFamilyGraphKind {
			continue
		}
		var run domain.Run
		if err := decodeRunGraph(row.cell("payload"), &run); err != nil || run.ID != row.text("entry_id") ||
			run.WorkflowID != run.WorkflowSnapshot.ID || run.ExecutionContext.WorkflowID != run.WorkflowID ||
			run.ExecutionContext.WorkflowVersion != run.WorkflowSnapshot.Version || !validProjectID(run.WorkflowID) ||
			run.WorkflowSnapshot.Version <= 0 || run.WorkflowSnapshot.Revision <= 0 {
			return nil, fmt.Errorf("%w: Run workflow coordinates", errCutoverFamilyWorkflow)
		}
		required[familyWorkflowKey(run.WorkflowSnapshot)] = true
		runs[run.ID] = run
	}
	if len(runs) != archive.Plan.RootRuns+archive.Plan.ChildRuns {
		return nil, fmt.Errorf("%w: Run workflow census", errCutoverFamilyWorkflow)
	}
	workflowIDs := make(map[string]bool, len(required))
	for key := range required {
		workflowIDs[key.id] = true
	}
	references := make(map[cutoverFamilyWorkflowReference][]string)
	for _, row := range native[runFamilyTable] {
		if row.number("kind") != runFamilyReceiptKind {
			continue
		}
		var attempt runFamilyReceipt
		if err := json.Unmarshal(row.cell("payload"), &attempt); err != nil || attempt.Sealed && attempt.Reference == nil {
			return nil, fmt.Errorf("%w: child workflow attempt receipt", errCutoverFamilyWorkflow)
		}
		child := row.text("entry_id")
		locator := inventory.locators[child]
		if attempt.Attempt != locator.Attempt || !validProjectID(attempt.Workflow) {
			return nil, fmt.Errorf("%w: child workflow attempt coordinates", errCutoverFamilyWorkflow)
		}
		if !attempt.Sealed {
			run, found := runs[child]
			if !found || run.WorkflowID != attempt.Workflow ||
				(run.WorkflowSnapshot.Generic != (attempt.Reference == nil)) ||
				attempt.Reference != nil && attempt.Reference.Fingerprint != familyWorkflowReferenceFingerprint(run.WorkflowSnapshot) {
				return nil, fmt.Errorf("%w: child workflow reference", errCutoverFamilyWorkflow)
			}
		}
		if attempt.Reference == nil {
			continue
		}
		if !attempt.Reference.valid() {
			return nil, fmt.Errorf("%w: invalid child workflow revision reference", errCutoverFamilyWorkflow)
		}
		workflowIDs[attempt.Workflow] = true
		key := cutoverFamilyWorkflowReference{id: attempt.Workflow, familyChildReference: *attempt.Reference}
		references[key] = append(references[key], locator.Project)
	}
	definitions := make(map[cutoverFamilyWorkflowKey]domain.WorkflowDefinition, len(required)+len(references))
	referenceDefinitions := make(map[cutoverFamilyWorkflowReference]domain.WorkflowDefinition, len(references))
	for _, row := range native[workflowTable] {
		if !workflowIDs[row.text("workflow_id")] {
			continue
		}
		definition, present, err := cutoverFamilyWorkflowDefinition(row)
		if err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		key := familyWorkflowKey(definition)
		reference := cutoverFamilyWorkflowReference{id: definition.ID,
			familyChildReference: familyChildReference{Generation: row.number("generation"), Fingerprint: familyWorkflowReferenceFingerprint(definition)}}
		_, referenced := references[reference]
		if !required[key] && !referenced {
			continue
		}
		if existing, found := definitions[key]; found && !workflowstore.SameRevision(existing, definition) {
			return nil, fmt.Errorf("%w: conflicting copies of exact workflow revision", errCutoverFamilyWorkflow)
		}
		definitions[key] = definition
		if referenced {
			referenceDefinitions[reference] = definition
		}
	}
	for reference, projects := range references {
		definition, found := referenceDefinitions[reference]
		if !found || definition.Generic {
			return nil, fmt.Errorf("%w: missing workflow reference generation", errCutoverFamilyWorkflow)
		}
		for _, project := range projects {
			if !domain.CatalogVisible(definition.ProjectID, definition.Shared, project) {
				return nil, fmt.Errorf("%w: workflow reference project scope", errCutoverFamilyWorkflow)
			}
		}
	}
	for _, run := range runs {
		definition, found := definitions[familyWorkflowKey(run.WorkflowSnapshot)]
		if !found {
			return nil, fmt.Errorf("%w: missing archived revision", errCutoverFamilyWorkflow)
		}
		if !matchesFamilyWorkflowRun(definition, run) {
			return nil, fmt.Errorf("%w: frozen workflow definition", errCutoverFamilyWorkflow)
		}
	}
	return sortedCutoverWorkflowDefinitions(definitions), nil
}

func sortedCutoverWorkflowDefinitions(definitions map[cutoverFamilyWorkflowKey]domain.WorkflowDefinition) []domain.WorkflowDefinition {
	result := slices.AppendSeq(make([]domain.WorkflowDefinition, 0, len(definitions)), maps.Values(definitions))
	slices.SortFunc(result, func(a, b domain.WorkflowDefinition) int {
		if diff := strings.Compare(a.ID, b.ID); diff != 0 {
			return diff
		}
		if a.Revision != b.Revision {
			return cmp.Compare(a.Revision, b.Revision)
		}
		if a.Version != b.Version {
			return cmp.Compare(a.Version, b.Version)
		}
		if a.Generic == b.Generic {
			return 0
		}
		if a.Generic {
			return 1
		}
		return -1
	})
	return result
}

func cutoverFamilyWorkflowDefinition(row ScyllaMySQLReverseNativeRow) (domain.WorkflowDefinition, bool, error) {
	var zero domain.WorkflowDefinition
	generic, deleted, operation := row.cell("generic"), row.cell("deleted"), row.cell("operation_id")
	if len(generic) != 1 || generic[0] > 1 || len(deleted) != 1 || deleted[0] > 1 || len(operation) != 16 {
		return zero, false, fmt.Errorf("%w: workflow row CQL flags", errCutoverFamilyWorkflow)
	}
	record := workflowRow{id: row.text("workflow_id"), generic: generic[0] == 1, deleted: deleted[0] == 1,
		key: int(row.number("revision_key")), version: row.number("row_version"), generation: row.number("generation"),
		revision: int(row.number("revision")), project: row.text("project_id"), op: gocql.UUID(operation), payload: row.cell("payload")}
	if record.key < 0 {
		// Deletion controls and final receipts share this CQL relation,
		// but describe deletion authority instead of a definition revision.
		// Their exact bytes remain covered by the native archive digest.
		if len(row.cell("revision_key")) != 4 || record.generic || record.deleted {
			return zero, false, fmt.Errorf("%w: workflow deletion control coordinates", errCutoverFamilyWorkflow)
		}
		control, err := decodeWorkflowDeletionRecord(workflowDeletionRecord{version: record.version,
			workflowDeletionTicket: workflowDeletionTicket{id: record.id, operation: record.op,
				generation: record.generation, revision: record.revision, project: record.project}}, record.key, record.payload)
		if err != nil || control.active() {
			return zero, false, fmt.Errorf("%w: invalid or active workflow deletion control", errCutoverFamilyWorkflow)
		}
		return zero, false, nil
	}
	if err := record.check(); err != nil {
		return zero, false, fmt.Errorf("%w: workflow row metadata", errCutoverFamilyWorkflow)
	}
	if record.deleted {
		return zero, false, nil
	}
	definition, err := record.definition()
	if err != nil {
		return zero, false, fmt.Errorf("%w: workflow row definition payload", errCutoverFamilyWorkflow)
	}
	return definition, true, nil
}

func matchesFamilyWorkflowRun(definition domain.WorkflowDefinition, run domain.Run) bool {
	if !definition.Generic && !domain.CatalogVisible(definition.ProjectID, definition.Shared, run.ExecutionContext.ProjectID) {
		return false
	}
	snapshot := run.WorkflowSnapshot
	// Only dispatch-time settings may differ from the catalog definition.
	definition.SandboxSnapshot, definition.ExecutorDefaults = snapshot.SandboxSnapshot, snapshot.ExecutorDefaults
	if run.ExecutionContext.ParentRunID != "" {
		definition.AutoSelectSandbox = false
		definition.SandboxProfileID = snapshot.SandboxProfileID
	} else if definition.AutoSelectSandbox {
		definition.SandboxProfileID = snapshot.SandboxProfileID
	}
	return workflowstore.SameRevision(definition, snapshot)
}
