// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func (r *WorkflowsRepo) SaveWorkflow(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.saveWorkflow(wf, wf.Revision > 0)
}

// PutWorkflow permits importing a new workflow with a supplied revision. Once
// a head has been deleted, recreating that ID still requires revision zero.
func (r *WorkflowsRepo) PutWorkflow(wf domain.WorkflowDefinition) error {
	_, err := r.saveWorkflow(wf, false)
	return err
}

func (r *WorkflowsRepo) saveWorkflow(wf domain.WorkflowDefinition, requireExisting bool) (domain.WorkflowDefinition, error) {
	if !validProjectID(wf.ID) {
		return domain.WorkflowDefinition{}, apperr.New(apperr.Invalid, "invalid workflow id")
	}
	return mutateWorkflow(func(ctx context.Context) (domain.WorkflowDefinition, error) {
		current, err := r.row(ctx, wf.ID, false, 0)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if current.live() {
			return r.editWorkflow(ctx, current, wf, nil, false, false, nil)
		}
		if requireExisting || current.deleted && wf.Revision > 0 {
			return domain.WorkflowDefinition{}, apperr.Newf(apperr.Conflict, "workflow %s not found", wf.ID)
		}
		next, err := initializeWorkflow(current, wf)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		next.Version, next.PublishedRevision = max(1, next.Version), 0
		next.Status = workflowStatusOr(next.Status, "draft")
		if err := r.validateWorkflow(ctx, next, nil); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		err = r.createWorkflow(ctx, current, next, next)
		return next, err
	})
}

// PutGenericTemplate replaces a platform bundle during explicit import.
// Interactive edits preserve the current bundled definitions.
func (r *WorkflowsRepo) PutGenericTemplate(template workflowstore.GenericTemplate) error {
	wf := template.Workflow
	wf.ID = strings.TrimSpace(wf.ID)
	if !validProjectID(wf.ID) {
		return apperr.New(apperr.Invalid, "invalid workflow id")
	}
	if wf.Name == "" {
		wf.Name = wf.ID
	}
	_, err := mutateWorkflow(func(ctx context.Context) (domain.WorkflowDefinition, error) {
		current, err := r.row(ctx, wf.ID, true, 0)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if current.live() {
			next := wf
			if next.Revision == 0 {
				next.Revision = current.revision
			}
			bundle := template
			return r.editWorkflow(ctx, current, next, &bundle, true, false, nil)
		}
		next, err := initializeWorkflow(current, wf)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		bundle := template
		bundle.Workflow = next
		if err := r.validateWorkflow(ctx, next, &bundle); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		err = r.createWorkflow(ctx, current, next, bundle)
		return next, err
	})
	return err
}

func initializeWorkflow(current workflowRow, wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	now := time.Now().UTC()
	wf.Generic = current.generic
	if current.generic {
		wf = workflowstore.NormalizeGeneric(wf)
		wf.Revision, wf.Version = max(1, wf.Revision), max(1, wf.Version)
		if wf.CreatedAt.IsZero() {
			wf.CreatedAt = now
		}
		if wf.UpdatedAt.IsZero() {
			wf.UpdatedAt = now
		}
	} else {
		wf.Revision = current.revision + 1
		wf.CreatedAt, wf.UpdatedAt = now, now
	}
	if wf.Revision > math.MaxInt32 || current.generation == math.MaxInt64 {
		return domain.WorkflowDefinition{}, apperr.New(apperr.Conflict, "workflow revision limit reached")
	}
	return workflowstore.NormalizeDefinition(wf), nil
}

func (r *WorkflowsRepo) createWorkflow(ctx context.Context, current workflowRow, wf domain.WorkflowDefinition, payload any) error {
	if err := r.stageWorkflow(ctx, current); err != nil {
		return err
	}
	next, err := prepareWorkflowRow(current, wf, payload)
	if err != nil {
		return err
	}
	next.generation++
	return r.writeWorkflow(ctx, current, next, nil, nil)
}

func (r *WorkflowsRepo) UpdateGenericWorkflow(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	id := strings.TrimSpace(wf.ID)
	if !validProjectID(id) {
		return domain.WorkflowDefinition{}, workflowNotFound()
	}
	return mutateWorkflow(func(ctx context.Context) (domain.WorkflowDefinition, error) {
		current, err := r.row(ctx, id, true, 0)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		return r.editWorkflow(ctx, current, wf, nil, false, false, nil)
	})
}

func (r *WorkflowsRepo) UpdateGenericAgent(id string, agent domain.AgentDefinition) (domain.AgentDefinition, error) {
	id = strings.TrimSpace(id)
	if !validProjectID(id) {
		return domain.AgentDefinition{}, workflowNotFound()
	}
	return mutateWorkflow(func(ctx context.Context) (domain.AgentDefinition, error) {
		current, err := r.row(ctx, id, true, 0)
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		template, err := current.template()
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		template, saved, err := workflowstore.EditGenericAgent(template, agent, time.Now())
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		next, err := prepareWorkflowRow(current, template.Workflow, template)
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		return saved, r.writeWorkflow(ctx, current, next, nil, nil)
	})
}

func (r *WorkflowsRepo) editWorkflow(ctx context.Context, current workflowRow, next domain.WorkflowDefinition,
	imported *workflowstore.GenericTemplate, importing, publishing bool, genericFence *workflowRow,
) (domain.WorkflowDefinition, error) {
	var old domain.WorkflowDefinition
	var bundle *workflowstore.GenericTemplate
	if current.generic {
		existing, err := current.template()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		old, bundle = existing.Workflow, &existing
		if importing {
			bundle = imported
		}
	} else {
		var err error
		old, err = current.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
	}
	if next.Revision != old.Revision {
		return domain.WorkflowDefinition{}, workflowstore.RevisionConflict(old.Revision)
	}
	next = normalizeWorkflowEdit(next, old)
	if err := r.validateWorkflow(ctx, next, bundle); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if !publishing && workflowstore.SameContent(next, old) {
		if !importing {
			return old, nil
		}
		bundle.Workflow = old
		row, err := prepareWorkflowRow(current, old, *bundle)
		if err != nil || bytes.Equal(row.payload, current.payload) {
			return old, err
		}
		return old, r.writeWorkflow(ctx, current, row, nil, nil)
	}
	if old.Revision == math.MaxInt32 {
		return domain.WorkflowDefinition{}, apperr.New(apperr.Conflict, "workflow revision limit reached")
	}
	next.Revision, next.PublishedRevision = old.Revision+1, workflowstore.PublishedRevision(old)
	next.UpdatedAt = time.Now().UTC()
	if publishing {
		next.PublishedRevision = next.Revision
	}
	var payload any = next
	if bundle != nil {
		bundle.Workflow = next
		payload = *bundle
	}
	row, err := prepareWorkflowRow(current, next, payload)
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	var history *workflowRow
	// Generic releases have always kept graph-edit history only.
	if !current.generic || !publishing {
		snapshot, err := prepareWorkflowRow(current, old, old)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		snapshot.key, snapshot.updatedNS, snapshot.op = old.Revision, next.UpdatedAt.UnixNano(), row.op
		history = &snapshot
	}
	return next, r.writeWorkflow(ctx, current, row, history, genericFence)
}

func normalizeWorkflowEdit(next, old domain.WorkflowDefinition) domain.WorkflowDefinition {
	next.ID, next.Generic = old.ID, old.Generic
	if old.Generic {
		next = workflowstore.NormalizeGeneric(next)
		next.Status = workflowStatusOr(next.Status, old.Status)
		if next.CreatedAt.IsZero() {
			next.CreatedAt = old.CreatedAt
		}
		if len(next.Requirements) == 0 {
			next.Requirements = old.Requirements
		}
		if !next.AutoSelectSandbox && strings.TrimSpace(next.SandboxProfileID) == "" {
			next.SandboxProfileID = old.SandboxProfileID
		}
	} else {
		next.ProjectID = domain.KeepCatalogProjectID(next.ProjectID, old.ProjectID)
		next.CreatedAt = old.CreatedAt
		next.Status = workflowStatusOr(next.Status, "draft")
	}
	if next.Version == 0 {
		next.Version = old.Version
		if old.Generic {
			next.Version = max(1, next.Version)
		}
	}
	return workflowstore.NormalizeDefinition(next)
}

func workflowStatusOr(status, fallback string) string {
	if status != "" {
		return status
	}
	return fallback
}

func (r *WorkflowsRepo) validateWorkflow(ctx context.Context, wf domain.WorkflowDefinition, bundle *workflowstore.GenericTemplate) error {
	if wf.ProjectID != "" && !validProjectID(wf.ProjectID) {
		return apperr.New(apperr.Invalid, "invalid workflow project id")
	}
	lookups := r.lookups
	if bundle != nil {
		// Internal roles in a platform bundle are resolved against that bundle,
		// which may contain a different role than the same ID in the team catalog.
		bundled := make(map[string]bool, len(bundle.Agents))
		for _, agent := range bundle.Agents {
			bundled[agent.ID] = true
		}
		lookups.AgentScopes = func(ctx context.Context, wf domain.WorkflowDefinition) error {
			external := wf
			external.Nodes = nil
			for _, node := range wf.Nodes {
				id := strings.TrimSpace(node.AgentID)
				if id != "" && !domain.IsPreviewBuildAgent(id) && !bundled[id] {
					external.Nodes = append(external.Nodes, node)
				}
			}
			return validateWorkflowAgentCatalog(ctx, external, r.lookups.AgentScopes)
		}
	} else if lookups.AgentScopes == nil {
		lookups.AgentScopes = func(ctx context.Context, wf domain.WorkflowDefinition) error {
			return validateWorkflowAgentCatalog(ctx, wf, nil)
		}
	}
	return workflowstore.ValidateForPersistence(ctx, wf, lookups)
}

func validateWorkflowAgentCatalog(ctx context.Context, wf domain.WorkflowDefinition,
	lookup func(context.Context, domain.WorkflowDefinition) error,
) error {
	if lookup != nil {
		return lookup(ctx, wf)
	}
	for _, node := range wf.Nodes {
		if id := strings.TrimSpace(node.AgentID); id != "" && !domain.IsPreviewBuildAgent(id) {
			return apperr.New(apperr.Invalid, "workflow agent catalog is not configured")
		}
	}
	return nil
}

func (r *WorkflowsRepo) DeleteWorkflow(id string) error {
	if !validProjectID(id) {
		return workflowNotFound()
	}
	if r.references.table != "" {
		return apperr.New(apperr.Conflict, "workflow deletion requires the fenced coordinator")
	}
	_, err := mutateWorkflow(func(ctx context.Context) (struct{}, error) {
		current, err := r.row(ctx, id, false, 0)
		if err != nil {
			return struct{}{}, err
		}
		if !current.live() {
			return struct{}{}, workflowNotFound()
		}
		next, err := advanceWorkflowRow(current)
		if err != nil {
			return struct{}{}, err
		}
		next.deleted, next.payload, next.updatedNS = true, nil, time.Now().UnixNano()
		return struct{}{}, r.writeWorkflow(ctx, current, next, nil, nil)
	})
	return err
}

func (r *WorkflowsRepo) PublishWorkflow(id string) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(id, false, nil)
}

func (r *WorkflowsRepo) PublishGenericWorkflow(id string) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(strings.TrimSpace(id), true, nil)
}

func (r *WorkflowsRepo) PublishWorkflowForSnapshot(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(wf.ID, wf.Generic, &wf)
}

func (r *WorkflowsRepo) publishWorkflow(id string, generic bool, expected *domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	if !validProjectID(id) {
		return domain.WorkflowDefinition{}, workflowNotFound()
	}
	return mutateWorkflow(func(ctx context.Context) (domain.WorkflowDefinition, error) {
		var current workflowRow
		var fence *workflowRow
		var err error
		if expected == nil {
			current, err = r.row(ctx, id, generic, 0)
		} else {
			var heads workflowHeads
			heads, err = r.heads(ctx, id)
			current = heads.effective()
			if !generic {
				fence = &heads.generic
			}
		}
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		old, err := current.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if err := workflowstore.CheckSnapshot(expected, old); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if !workflowstore.NeedsPublish(old) {
			return old, nil
		}
		if old.Version == math.MaxInt && workflowstore.PublishedRevision(old) != 0 {
			return domain.WorkflowDefinition{}, apperr.New(apperr.Conflict, "workflow version limit reached")
		}
		next := old
		next.Version, next.Status = workflowstore.NextVersion(old), "published"
		return r.editWorkflow(ctx, current, next, nil, false, true, fence)
	})
}

func mutateWorkflow[T any](mutate func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(context.Background(), workflowTimeout)
	defer cancel()
	for attempt := 0; attempt < workflowMaxRetries; attempt++ {
		value, err := mutate(ctx)
		if !errors.Is(err, errWorkflowRetry) {
			return value, err
		}
	}
	var zero T
	return zero, apperr.New(apperr.Conflict, "workflow changed concurrently")
}

func advanceWorkflowRow(current workflowRow) (workflowRow, error) {
	if current.version == math.MaxInt64 {
		return workflowRow{}, apperr.New(apperr.Conflict, "workflow row version limit reached")
	}
	next := current
	var err error
	next.op, err = gocql.RandomUUID()
	next.version++
	return next, err
}

func prepareWorkflowRow(current workflowRow, wf domain.WorkflowDefinition, payload any) (workflowRow, error) {
	next, err := advanceWorkflowRow(current)
	if err != nil {
		return workflowRow{}, err
	}
	next.project, next.revision, next.deleted, next.updatedNS = wf.ProjectID, wf.Revision, false, wf.UpdatedAt.UnixNano()
	next.payload, err = json.Marshal(payload)
	if err != nil {
		return workflowRow{}, err
	}
	if len(next.payload) > workflowMaxPayload {
		return workflowRow{}, apperr.New(apperr.Invalid, "workflow catalog payload exceeds 4 MiB")
	}
	return next, nil
}

func (r *WorkflowsRepo) insertWorkflowRow(batch *gocql.Batch, row workflowRow) {
	batch.Query("INSERT INTO "+r.authority+" (workflow_id,generic,revision_key,"+workflowColumns+
		") VALUES (?,?,?,?,?,?,?,?,?,?,?) IF NOT EXISTS", row.id, row.generic, row.key, row.version,
		row.generation, row.revision, row.project, row.deleted, row.op, row.updatedNS, row.payload)
}

func (r *WorkflowsRepo) workflowWriteBatch(ctx context.Context) *gocql.Batch {
	batch := r.session.Batch(gocql.LoggedBatch).WithContext(ctx).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	return batch
}

func (r *WorkflowsRepo) updateWorkflowHead(batch *gocql.Batch, current, next workflowRow) {
	if current.exists() {
		batch.Query("UPDATE "+r.authority+" SET row_version=?,generation=?,revision=?,project_id=?,deleted=?,operation_id=?,updated_ns=?,payload=?"+
			" WHERE workflow_id=? AND generic=? AND revision_key=0 IF row_version=? AND operation_id=?",
			next.version, next.generation, next.revision, next.project, next.deleted, next.op, next.updatedNS, next.payload,
			next.id, next.generic, current.version, current.op)
	} else {
		r.insertWorkflowRow(batch, next)
	}
}

func (r *WorkflowsRepo) requireGenericHead(batch *gocql.Batch, current workflowRow, operation gocql.UUID) {
	if current.exists() {
		r.guardWorkflowHead(batch, current)
		return
	}
	r.insertWorkflowRow(batch, workflowRow{
		id: current.id, generic: true, version: 1, deleted: true, op: operation, updatedNS: time.Now().UnixNano(),
	})
}

func (r *WorkflowsRepo) guardWorkflowHead(batch *gocql.Batch, current workflowRow) {
	batch.Query("UPDATE "+r.authority+" SET row_version=? WHERE workflow_id=? AND generic=? AND revision_key=0"+
		" IF row_version=? AND operation_id=?", current.version, current.id, current.generic, current.version, current.op)
}

func (r *WorkflowsRepo) writeWorkflow(ctx context.Context, current, next workflowRow, history, genericFence *workflowRow) error {
	if err := next.check(); err != nil {
		return err
	}
	batch := r.workflowWriteBatch(ctx)
	if r.references.table != "" {
		if err := r.fenceWorkflowEdit(ctx, batch, next.id, next.op); err != nil {
			return err
		}
	}
	r.updateWorkflowHead(batch, current, next)
	if history != nil {
		r.insertWorkflowRow(batch, *history)
	}
	if genericFence != nil {
		// The caller authorized the regular head selected by the effective
		// lookup. Use a durable, invisible sentinel to fence concurrent generic
		// import while keeping the graph write in the same LWT partition.
		if genericFence.live() {
			return errWorkflowRetry
		}
		r.requireGenericHead(batch, *genericFence, next.op)
	}
	applied, result, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if result != nil {
		err = errors.Join(err, result.Close())
	}
	if err == nil {
		if !applied {
			return errWorkflowRetry
		}
		return nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, confirmErr := r.row(check, next.id, next.generic, 0)
	if confirmErr == nil && observed.version == next.version && observed.op == next.op {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrWorkflowCommitUnknown, errors.Join(err, confirmErr))
}
