// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"gorm.io/gorm"
)

var _ workflowstore.Store = (*CatalogRepo)(nil)
var _ workflowstore.EvaluationWorkflows = (*CatalogRepo)(nil)
var _ workflowstore.ContextReader = (*CatalogRepo)(nil)

// catalogWrite runs a read-modify-write command with a fresh transaction on
// a retriable deadlock. The caller locks the affected catalog row before reads.
func (r *CatalogRepo) catalogWrite(command func(*CatalogRepo) error) error {
	if _, inTransaction := r.DB.Statement.ConnPool.(gorm.TxCommitter); inTransaction {
		return command(r) // The owning transaction handles rollback and retry.
	}
	return RetryDeadlock(func() error {
		return r.DB.Transaction(func(tx *gorm.DB) error {
			catalog := *r
			catalog.deps = &deps{DB: tx}
			return command(&catalog)
		}, r.admissionTxOptions()...)
	})
}

func (r *CatalogRepo) lockStoredWorkflow(id string) (domain.WorkflowDefinition, bool, error) {
	return readStoredWorkflow(r.locking(r.DB), id)
}

func readStoredWorkflow(query *gorm.DB, id string) (domain.WorkflowDefinition, bool, error) {
	var row payloadRow
	err := query.Table("workflows").Select("payload").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.WorkflowDefinition{}, false, nil
	}
	if err != nil {
		return domain.WorkflowDefinition{}, false, err
	}
	var workflow domain.WorkflowDefinition
	if err := json.Unmarshal(row.Payload, &workflow); err != nil {
		return domain.WorkflowDefinition{}, false, err
	}
	return workflowstore.NormalizeDefinition(workflow), true, nil
}

func (r *CatalogRepo) ReadWorkflowForEvaluation(id string) (domain.WorkflowDefinition, bool, error) {
	return r.WorkflowContext(context.Background(), id)
}

func (r *CatalogRepo) WorkflowContext(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
	db := r.DB.WithContext(ctx)
	if template, found, err := readGenericTemplate(db, id); err != nil || found {
		if err == nil && template.Workflow.ID != strings.TrimSpace(id) {
			err = errors.New("generic workflow definition disagrees with its catalog key")
		}
		return template.Workflow, found && err == nil, err
	}
	workflow, storedID, err := readCatalogAsset[domain.WorkflowDefinition](db, "workflows", id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.WorkflowDefinition{}, false, nil
	}
	return workflowstore.NormalizeDefinition(workflow), storedID != "" && err == nil, err
}

func (r *CatalogRepo) WorkflowsContext(ctx context.Context) ([]domain.WorkflowDefinition, error) {
	db := r.DB.WithContext(ctx)
	var templates []genericTemplateRow
	if err := db.Select("id", "payload").Order("id").Find(&templates).Error; err != nil {
		return nil, err
	}
	reserved := make(map[string]bool, len(templates))
	generic := make([]domain.WorkflowDefinition, 0, len(templates))
	for _, row := range templates {
		template, err := decodeGenericTemplate(row.Payload)
		if err != nil || template.Workflow.ID != row.ID {
			return nil, errors.New("invalid catalog template workflow")
		}
		reserved[row.ID] = true
		generic = append(generic, template.Workflow)
	}
	var rows []workflowRow
	if err := db.Select("id", "payload").Find(&rows).Error; err != nil {
		return nil, err
	}
	stored := make([]domain.WorkflowDefinition, 0, len(rows)+len(templates))
	for _, row := range rows {
		if reserved[row.ID] {
			continue
		}
		var wf domain.WorkflowDefinition
		if err := json.Unmarshal(row.Payload, &wf); err != nil || wf.ID != row.ID {
			return nil, errors.New("invalid stored workflow definition")
		}
		stored = append(stored, workflowstore.NormalizeDefinition(wf))
	}
	sort.SliceStable(stored, func(i, j int) bool { return stored[i].UpdatedAt.After(stored[j].UpdatedAt) })
	return append(stored, generic...), nil
}

func (r *CatalogRepo) SaveWorkflowForEvaluation(v, previous domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	var saved domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		if _, exists, err := readGenericTemplate(tx.locking(tx.DB), v.ID); err != nil {
			return err
		} else if exists {
			return apperr.New(apperr.Conflict, "workflow revision conflict: workflow ID is reserved")
		}
		old, exists, err := tx.lockStoredWorkflow(v.ID)
		if err != nil {
			return err
		}
		if exists != (previous.ID != "") || exists && (old.ID != previous.ID || old.ProjectID != previous.ProjectID ||
			old.Shared != previous.Shared || old.Generic != previous.Generic || old.Version != previous.Version ||
			old.Revision != previous.Revision || !old.UpdatedAt.Equal(previous.UpdatedAt)) {
			return workflowstore.RevisionConflict(old.Revision)
		}
		if v.Generic || v.Shared || exists && v.ProjectID != previous.ProjectID {
			return apperr.New(apperr.Conflict, "workflow scope changed")
		}
		saved, err = tx.writeStoredWorkflow(v, old, exists, false)
		return err
	})
	return saved, err
}

// PutWorkflow retains the seed/import behavior that allows a supplied revision
// for a new workflow. Interactive saves use SaveWorkflow.
func (r *CatalogRepo) PutWorkflow(v domain.WorkflowDefinition) error {
	_, err := r.saveWorkflow(v, false)
	return err
}

func (r *CatalogRepo) SaveWorkflow(v domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	return r.saveWorkflow(v, v.Revision > 0)
}

func (r *CatalogRepo) saveWorkflow(v domain.WorkflowDefinition, requireExisting bool) (domain.WorkflowDefinition, error) {
	var saved domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		old, exists, err := tx.lockStoredWorkflow(v.ID)
		if err != nil {
			return err
		}
		if requireExisting && !exists {
			return apperr.Newf(apperr.Conflict, "workflow %s not found", v.ID)
		}
		saved, err = tx.writeStoredWorkflow(v, old, exists, false)
		return err
	})
	return saved, err
}

func workflowNeedsPublish(v domain.WorkflowDefinition) bool {
	return workflowstore.NeedsPublish(v)
}

// PublishWorkflow publishes the current stored definition under its row lock.
func (r *CatalogRepo) PublishWorkflow(id string) (domain.WorkflowDefinition, error) {
	var published domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		old, exists, err := tx.lockStoredWorkflow(id)
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("workflow not found")
		}
		if !workflowNeedsPublish(old) {
			published = old
			return nil
		}
		next := old
		next.Version = workflowstore.NextVersion(old)
		next.Status = "published"
		published, err = tx.writeStoredWorkflow(next, old, true, true)
		return err
	})
	return published, err
}

// writeStoredWorkflow writes the definition and its history in the caller's
// transaction. The caller must have loaded the existing definition with its lock.
func (r *CatalogRepo) writeStoredWorkflow(v, old domain.WorkflowDefinition, ok, publishing bool) (domain.WorkflowDefinition, error) {
	if strings.TrimSpace(v.ID) == "" || strings.TrimSpace(v.Name) == "" {
		return domain.WorkflowDefinition{}, errors.New("workflow id and name are required")
	}
	if err := workflowstore.ValidateDefinition(v); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	v = workflowstore.NormalizeDefinition(v)
	if !v.AutoSelectSandbox {
		if _, ok := r.Sandbox(v.SandboxProfileID); !ok {
			return domain.WorkflowDefinition{}, fmt.Errorf("sandbox profile %q not found", v.SandboxProfileID)
		}
	}
	now := time.Now().UTC()
	if ok {
		v.ProjectID = domain.KeepCatalogProjectID(v.ProjectID, old.ProjectID)
		if v.Revision != old.Revision {
			return domain.WorkflowDefinition{}, workflowstore.RevisionConflict(old.Revision)
		}
		if !publishing && workflowstore.SameContent(v, old) {
			return old, nil
		}
		v.PublishedRevision = workflowstore.PublishedRevision(old)
		v.Revision = old.Revision + 1
		v.CreatedAt = old.CreatedAt
		if v.Version == 0 {
			v.Version = old.Version
		}
	} else {
		v.PublishedRevision = 0
		v.Revision = 1
		v.CreatedAt = now
		if v.Version == 0 {
			v.Version = 1
		}
	}
	if err := r.validateWorkflowNotifications(v); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if v.Status == "" {
		v.Status = "draft"
	}
	if publishing {
		v.PublishedRevision = v.Revision
	}
	v.UpdatedAt = now
	if ok {
		if err := r.snapshotRevision("workflow", old.ID, old.Name, old.Version, old.Revision, old); err != nil {
			return domain.WorkflowDefinition{}, err
		}
	}
	values := map[string]any{
		"id": v.ID, "name": v.Name, "version": v.Version, "revision": v.Revision, "status": v.Status,
		"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}
	if !ok {
		err := r.DB.Table("workflows").Create(values).Error
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return domain.WorkflowDefinition{}, apperr.New(apperr.Conflict, "workflow revision conflict: workflow already exists")
		}
		return v, err
	}
	return v, upsert(r.DB, "workflows", values)
}

// DeleteWorkflow removes a LOOP definition. Historical runs keep their own
// WorkflowSnapshot, so already-finished runs stay fully readable afterwards.
func (r *CatalogRepo) DeleteWorkflow(id string) error {
	if _, ok := r.storedWorkflow(id); !ok {
		return fmt.Errorf("workflow not found")
	}
	return r.DB.Table("workflows").Where("id = ?", id).Delete(nil).Error
}

func (r *CatalogRepo) DeleteWorkflowForSnapshot(ctx context.Context, expected domain.WorkflowDefinition) error {
	catalog := *r
	catalog.deps = &deps{DB: r.DB.WithContext(ctx)}
	return catalog.catalogWrite(func(tx *CatalogRepo) error {
		if _, reserved, err := readGenericTemplate(tx.locking(tx.DB), expected.ID); err != nil {
			return err
		} else if reserved {
			return apperr.New(apperr.Conflict, "workflow ID is reserved")
		}
		old, found, err := tx.lockStoredWorkflow(expected.ID)
		if err != nil {
			return err
		}
		if !found || old.ID != expected.ID || old.Generic || expected.Generic || old.ProjectID != expected.ProjectID ||
			old.Shared != expected.Shared || old.Revision != expected.Revision || old.Version != expected.Version ||
			!old.CreatedAt.Equal(expected.CreatedAt) || !old.UpdatedAt.Equal(expected.UpdatedAt) {
			return workflowstore.RevisionConflict(old.Revision)
		}
		return tx.DB.Table("workflows").Where("id = ?", old.ID).Delete(nil).Error
	})
}

func (r *CatalogRepo) WorkflowRevisions(workflowID string) []domain.DefinitionRevision {
	_, generic := r.GenericWorkflowByID(workflowID)
	revisions := r.Revisions("workflow", workflowID)
	matching := revisions[:0]
	for _, revision := range revisions {
		if workflowRevisionMatches(revision, workflowID, generic) {
			matching = append(matching, revision)
		}
	}
	return matching
}

func (r *CatalogRepo) WorkflowRevision(workflowID, revisionID string) (domain.DefinitionRevision, bool) {
	revision, found := r.Revision(revisionID)
	if !found {
		return domain.DefinitionRevision{}, false
	}
	_, generic := r.GenericWorkflowByID(workflowID)
	if !workflowRevisionMatches(revision, workflowID, generic) {
		return domain.DefinitionRevision{}, false
	}
	return revision, true
}

func workflowRevisionMatches(revision domain.DefinitionRevision, workflowID string, generic bool) bool {
	if revision.Kind != "workflow" || revision.EntityID != workflowID {
		return false
	}
	// A historical project definition may still occupy a reserved template
	// ID. Its snapshots must stay out of the global template's history.
	var source struct {
		ID      string `json:"id"`
		Generic bool   `json:"generic"`
	}
	return json.Unmarshal(revision.Payload, &source) == nil && source.ID == workflowID && source.Generic == generic
}

func (r *CatalogRepo) RestoreWorkflowRevision(id string) (domain.WorkflowDefinition, error) {
	rev, ok := r.Revision(id)
	if !ok || rev.Kind != "workflow" {
		return domain.WorkflowDefinition{}, errors.New("revision not found")
	}
	var wf domain.WorkflowDefinition
	if err := json.Unmarshal(rev.Payload, &wf); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	if wf.ID != rev.EntityID {
		return domain.WorkflowDefinition{}, errors.New("invalid workflow revision")
	}
	if _, generic := r.GenericWorkflowByID(wf.ID); generic != wf.Generic {
		return domain.WorkflowDefinition{}, errors.New("revision not found")
	}
	if wf.Generic {
		return r.restoreGenericWorkflow(wf)
	}
	var saved domain.WorkflowDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		old, exists, err := tx.lockStoredWorkflow(wf.ID)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("workflow %s not found", wf.ID)
		}
		wf.Revision = old.Revision
		wf.Version = max(wf.Version, old.Version)
		saved, err = tx.writeStoredWorkflow(wf, old, true, false)
		return err
	})
	return saved, err
}
