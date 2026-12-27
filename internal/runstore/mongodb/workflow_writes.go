// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func (r *WorkflowsRepo) SaveWorkflow(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.saveWorkflow(wf, wf.Revision > 0)
}

// PutWorkflow is for explicit seed/import callers. Interactive editors use
// SaveWorkflow so a positive stale revision cannot recreate a deleted row.
func (r *WorkflowsRepo) PutWorkflow(wf domain.WorkflowDefinition) error {
	_, err := r.saveWorkflow(wf, false)
	return err
}

func (r *WorkflowsRepo) saveWorkflow(wf domain.WorkflowDefinition, requireExisting bool) (domain.WorkflowDefinition, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.WorkflowDefinition, error) {
		key := workflowKey{ID: wf.ID}
		current, err := r.lockWorkflowDoc(ctx, key)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.WorkflowDefinition{}, err
		}
		if !exists || current.Deleted {
			if requireExisting || current.Deleted && wf.Revision > 0 {
				return domain.WorkflowDefinition{}, apperr.Newf(apperr.Conflict, "workflow %s not found", wf.ID)
			}
			latest := workflowDoc{ID: key, Generation: current.Generation + 1, Revision: current.Revision}
			return r.createWorkflow(ctx, latest, wf, exists)
		}
		old, err := current.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		return r.editWorkflow(ctx, current, old, wf, false)
	})
}

func normalizeRegularWorkflow(wf domain.WorkflowDefinition) domain.WorkflowDefinition {
	wf.Generic = false
	return workflowstore.NormalizeDefinition(wf)
}

func (r *WorkflowsRepo) createWorkflow(ctx context.Context, doc workflowDoc, wf domain.WorkflowDefinition, replace bool) (domain.WorkflowDefinition, error) {
	wf = normalizeRegularWorkflow(wf)
	now := time.Now().UTC()
	wf.Revision, wf.PublishedRevision = doc.Revision+1, 0
	wf.CreatedAt, wf.UpdatedAt = now, now
	if wf.Version < 1 {
		wf.Version = 1
	}
	if wf.Status == "" {
		wf.Status = "draft"
	}
	if err := r.validateWorkflow(ctx, wf); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	return wf, r.writeWorkflowDoc(ctx, doc, wf, wf, replace)
}

func (r *WorkflowsRepo) editWorkflow(ctx context.Context, doc workflowDoc, old, next domain.WorkflowDefinition, publishing bool) (domain.WorkflowDefinition, error) {
	if next.Revision != old.Revision {
		return domain.WorkflowDefinition{}, workflowstore.RevisionConflict(old.Revision)
	}
	next = normalizeRegularWorkflow(next)
	nextProjectID := domain.KeepCatalogProjectID(next.ProjectID, old.ProjectID)
	if nextProjectID != old.ProjectID && old.ProjectID != "" {
		projects := ProjectsRepo{db: r.db}
		if _, err := projects.lockProject(ctx, old.ProjectID, nil); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.WorkflowDefinition{}, err
		}
	}
	next.ProjectID = nextProjectID
	next.CreatedAt = old.CreatedAt
	if next.Version == 0 {
		next.Version = old.Version
	}
	if next.Status == "" {
		next.Status = "draft"
	}
	if err := r.validateWorkflow(ctx, next); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if !publishing && workflowstore.SameContent(next, old) {
		return old, nil
	}
	next.PublishedRevision = workflowstore.PublishedRevision(old)
	next.Revision, next.UpdatedAt = old.Revision+1, time.Now().UTC()
	if publishing {
		next.PublishedRevision = next.Revision
	}
	if err := r.snapshotWorkflowRevision(ctx, doc, old, next.UpdatedAt); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	return next, r.writeWorkflowDoc(ctx, doc, next, next, true)
}

func (r *WorkflowsRepo) writeWorkflowDoc(ctx context.Context, doc workflowDoc, wf domain.WorkflowDefinition, payload any, replace bool) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	doc.Payload, doc.Revision, doc.UpdatedAtNS = data, wf.Revision, wf.UpdatedAt.UnixNano()
	doc.Deleted = false
	collection := r.db.Collection(workflowEntries)
	if replace {
		_, err = collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
		return err
	}
	_, err = collection.InsertOne(ctx, doc)
	if mongo.IsDuplicateKeyError(err) {
		return errWriteRace
	}
	return err
}

func (r *WorkflowsRepo) DeleteWorkflow(id string) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		doc, err := r.lockWorkflowDoc(ctx, workflowKey{ID: id})
		if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted {
			return struct{}{}, apperr.New(apperr.NotFound, "workflow not found")
		}
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, r.tombstoneWorkflow(ctx, doc)
	})
	return err
}

func (r *WorkflowsRepo) tombstoneWorkflow(ctx context.Context, doc workflowDoc) error {
	doc.Deleted, doc.Payload, doc.UpdatedAtNS = true, nil, time.Now().UnixNano()
	_, err := r.db.Collection(workflowEntries).ReplaceOne(ctx, idFilter(doc.ID), doc)
	return err
}

func (r *WorkflowsRepo) PublishWorkflow(id string) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(workflowKey{ID: id}, nil)
}

func (r *WorkflowsRepo) PublishWorkflowForSnapshot(expected domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(workflowKey{ID: expected.ID, Generic: expected.Generic}, &expected)
}

func (r *WorkflowsRepo) publishWorkflow(key workflowKey, expected *domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.WorkflowDefinition, error) {
		selected := key
		if expected != nil {
			doc, err := r.resolveWorkflowDoc(ctx, key.ID)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return domain.WorkflowDefinition{}, apperr.New(apperr.NotFound, "workflow not found")
			}
			if err != nil {
				return domain.WorkflowDefinition{}, err
			}
			selected = doc.ID
		}
		doc, old, err := r.lockLiveWorkflow(ctx, selected)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if err := workflowstore.CheckSnapshot(expected, old); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if !workflowstore.NeedsPublish(old) {
			return old, nil
		}
		next := old
		next.Version, next.Status = workflowstore.NextVersion(old), "published"
		if !selected.Generic {
			return r.editWorkflow(ctx, doc, old, next, true)
		}
		template, err := doc.template()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		next.Revision, next.PublishedRevision = old.Revision+1, old.Revision+1
		next.UpdatedAt = time.Now().UTC()
		if err := r.validateWorkflow(ctx, next); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		template.Workflow = next
		return next, r.writeWorkflowDoc(ctx, doc, next, template, true)
	})
}

func (r *WorkflowsRepo) lockLiveWorkflow(ctx context.Context, key workflowKey) (workflowDoc, domain.WorkflowDefinition, error) {
	doc, err := r.lockWorkflowDoc(ctx, key)
	if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted {
		return workflowDoc{}, domain.WorkflowDefinition{}, apperr.New(apperr.NotFound, "workflow not found")
	}
	if err != nil {
		return workflowDoc{}, domain.WorkflowDefinition{}, err
	}
	wf, err := doc.definition()
	return doc, wf, err
}

// PutGenericTemplate is an explicit platform import. Interactive workflow
// changes must use UpdateGenericWorkflow and leave all bundled assets intact.
func (r *WorkflowsRepo) PutGenericTemplate(template workflowstore.GenericTemplate) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.WorkflowDefinition, error) {
		wf := template.Workflow
		wf.ID = strings.TrimSpace(wf.ID)
		if wf.Name == "" {
			wf.Name = wf.ID
		}
		key := workflowKey{ID: wf.ID, Generic: true}
		doc, err := r.lockWorkflowDoc(ctx, key)
		if errors.Is(err, mongo.ErrNoDocuments) {
			wf = workflowstore.NormalizeDefinition(workflowstore.NormalizeGeneric(wf))
			now := time.Now().UTC()
			wf.Revision = max(1, wf.Revision)
			wf.Version = max(1, wf.Version)
			if wf.CreatedAt.IsZero() {
				wf.CreatedAt = now
			}
			if wf.UpdatedAt.IsZero() {
				wf.UpdatedAt = now
			}
			if err := r.validateWorkflow(ctx, wf); err != nil {
				return domain.WorkflowDefinition{}, err
			}
			template.Workflow = wf
			return wf, r.writeWorkflowDoc(ctx, workflowDoc{ID: key, Generation: 1}, wf, template, false)
		}
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		old, err := doc.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if wf.Revision == 0 {
			wf.Revision = old.Revision
		}
		return r.editGenericWorkflow(ctx, doc, old, wf, template, true)
	})
	return err
}

func (r *WorkflowsRepo) UpdateGenericWorkflow(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.WorkflowDefinition, error) {
		doc, old, err := r.lockLiveWorkflow(ctx, workflowKey{ID: strings.TrimSpace(wf.ID), Generic: true})
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		template, err := doc.template()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		return r.editGenericWorkflow(ctx, doc, old, wf, template, false)
	})
}

func (r *WorkflowsRepo) UpdateGenericAgent(id string, agent domain.AgentDefinition) (domain.AgentDefinition, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.AgentDefinition, error) {
		doc, err := r.lockWorkflowDoc(ctx, workflowKey{ID: strings.TrimSpace(id), Generic: true})
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		template, err := doc.template()
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		template, saved, err := workflowstore.EditGenericAgent(template, agent, time.Now())
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		return saved, r.writeWorkflowDoc(ctx, doc, template.Workflow, template, true)
	})
}

func (r *WorkflowsRepo) editGenericWorkflow(ctx context.Context, doc workflowDoc, old, next domain.WorkflowDefinition,
	template workflowstore.GenericTemplate, importing bool,
) (domain.WorkflowDefinition, error) {
	if next.Revision != old.Revision {
		return domain.WorkflowDefinition{}, workflowstore.RevisionConflict(old.Revision)
	}
	next.ID = old.ID
	next = workflowstore.NormalizeGeneric(next)
	if next.Version == 0 {
		next.Version = max(1, old.Version)
	}
	if next.Status == "" {
		next.Status = old.Status
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = old.CreatedAt
	}
	if len(next.Requirements) == 0 {
		next.Requirements = old.Requirements
	}
	if !next.AutoSelectSandbox && strings.TrimSpace(next.SandboxProfileID) == "" {
		next.SandboxProfileID = old.SandboxProfileID
	}
	next = workflowstore.NormalizeDefinition(next)
	if err := r.validateWorkflow(ctx, next); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if workflowstore.SameContent(next, old) {
		if importing {
			template.Workflow = old
			return old, r.writeWorkflowDoc(ctx, doc, old, template, true)
		}
		return old, nil
	}
	next.Revision, next.PublishedRevision = old.Revision+1, workflowstore.PublishedRevision(old)
	next.UpdatedAt = time.Now().UTC()
	if err := r.snapshotWorkflowRevision(ctx, doc, old, next.UpdatedAt); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	template.Workflow = next
	return next, r.writeWorkflowDoc(ctx, doc, next, template, true)
}

func (r *WorkflowsRepo) PublishGenericWorkflow(id string) (domain.WorkflowDefinition, error) {
	return r.publishWorkflow(workflowKey{ID: strings.TrimSpace(id), Generic: true}, nil)
}
