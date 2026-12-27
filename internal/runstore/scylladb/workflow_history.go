// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

const workflowHistoryLimit = 20

type workflowRevisionAddress struct {
	id         string
	generic    bool
	generation int64
	revision   int
}

func (a workflowRevisionAddress) encode() string {
	family := "r"
	if a.generic {
		family = "g"
	}
	return "scwf1." + base64.RawURLEncoding.EncodeToString([]byte(a.id)) + "." + family +
		"." + strconv.FormatInt(a.generation, 16) + "." + strconv.FormatInt(int64(a.revision), 16)
}

func parseWorkflowRevisionID(id string) (workflowRevisionAddress, bool) {
	if len(id) > 300 {
		return workflowRevisionAddress{}, false
	}
	parts := strings.Split(id, ".")
	if len(parts) != 5 || parts[0] != "scwf1" || parts[2] != "r" && parts[2] != "g" {
		return workflowRevisionAddress{}, false
	}
	workflowID, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !validProjectID(string(workflowID)) {
		return workflowRevisionAddress{}, false
	}
	generation, err := strconv.ParseInt(parts[3], 16, 64)
	if err != nil || generation <= 0 {
		return workflowRevisionAddress{}, false
	}
	revision, err := strconv.ParseInt(parts[4], 16, 32)
	if err != nil || revision <= 0 {
		return workflowRevisionAddress{}, false
	}
	address := workflowRevisionAddress{id: string(workflowID), generic: parts[2] == "g", generation: generation, revision: int(revision)}
	return address, address.encode() == id
}

func (a workflowRevisionAddress) visibleFrom(head workflowRow) bool {
	return head.live() && a.id == head.id && a.generic == head.generic &&
		a.generation == head.generation && a.revision < head.revision
}

func (row workflowRow) revisionDTO() (domain.DefinitionRevision, error) {
	wf, err := row.definition()
	if err != nil {
		return domain.DefinitionRevision{}, err
	}
	address := workflowRevisionAddress{id: row.id, generic: row.generic, generation: row.generation, revision: row.revision}
	return domain.DefinitionRevision{
		ID: address.encode(), Kind: "workflow", EntityID: wf.ID, Revision: wf.Revision, Version: wf.Version,
		Name: wf.Name, Summary: fmt.Sprintf("%s v%d #%d", wf.Name, wf.Version, wf.Revision),
		Payload: row.payload, CreatedAt: time.Unix(0, row.updatedNS).UTC(),
	}, nil
}

func (r *WorkflowsRepo) WorkflowRevisions(id string) []domain.DefinitionRevision {
	out, err := r.workflowRevisions(strings.TrimSpace(id), nil)
	if err != nil {
		return []domain.DefinitionRevision{}
	}
	return out
}

func (r *WorkflowsRepo) WorkflowRevisionsForSnapshot(wf domain.WorkflowDefinition) ([]domain.DefinitionRevision, error) {
	return r.workflowRevisions(wf.ID, &wf)
}

func (r *WorkflowsRepo) workflowRevisions(id string, expected *domain.WorkflowDefinition) ([]domain.DefinitionRevision, error) {
	if !validProjectID(id) {
		return nil, workflowNotFound()
	}
	ctx, cancel := context.WithTimeout(context.Background(), workflowTimeout)
	defer cancel()
	head, err := r.workflowHistoryHead(ctx, id, expected)
	if err != nil {
		return nil, err
	}
	stmt := "SELECT revision_key,generation,project_id FROM " + r.authority +
		" WHERE workflow_id=? AND generic=? AND revision_key>0 AND revision_key<? ORDER BY revision_key DESC"
	iter := r.session.Query(stmt, id, head.generic, head.revision).WithContext(ctx).
		Consistency(gocql.LocalQuorum).Idempotent(true).PageSize(workflowReadPage).Iter()
	var keys []int
	for len(keys) < workflowHistoryLimit {
		var key int
		var generation int64
		var project string
		if !iter.Scan(&key, &generation, &project) || generation < head.generation {
			break
		}
		if generation == head.generation && project == head.project {
			keys = append(keys, key)
		}
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	out := make([]domain.DefinitionRevision, 0, len(keys))
	for _, key := range keys {
		row, err := r.row(ctx, id, head.generic, key)
		if err != nil {
			return nil, err
		}
		if !matchesWorkflowHistory(row, head) {
			return nil, errWorkflowRowInvalid
		}
		revision, err := row.revisionDTO()
		if err != nil {
			return nil, err
		}
		out = append(out, revision)
	}
	if err := r.checkWorkflowHistoryHead(ctx, head, expected); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *WorkflowsRepo) WorkflowRevision(id, revisionID string) (domain.DefinitionRevision, bool) {
	out, found, err := r.workflowRevision(strings.TrimSpace(id), revisionID, nil)
	return out, found && err == nil
}

func (r *WorkflowsRepo) WorkflowRevisionForSnapshot(wf domain.WorkflowDefinition, revisionID string) (domain.DefinitionRevision, bool, error) {
	return r.workflowRevision(wf.ID, revisionID, &wf)
}

func (r *WorkflowsRepo) workflowRevision(id, revisionID string, expected *domain.WorkflowDefinition) (domain.DefinitionRevision, bool, error) {
	address, ok := parseWorkflowRevisionID(revisionID)
	if !ok || id != address.id {
		return domain.DefinitionRevision{}, false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), workflowTimeout)
	defer cancel()
	head, err := r.workflowHistoryHead(ctx, id, expected)
	if err != nil {
		return domain.DefinitionRevision{}, false, err
	}
	if !address.visibleFrom(head) {
		return domain.DefinitionRevision{}, false, nil
	}
	row, err := r.row(ctx, id, address.generic, address.revision)
	if err != nil || !matchesWorkflowHistory(row, head) {
		return domain.DefinitionRevision{}, false, err
	}
	if err := r.checkWorkflowHistoryHead(ctx, head, expected); err != nil {
		return domain.DefinitionRevision{}, false, err
	}
	revision, err := row.revisionDTO()
	return revision, err == nil, err
}

func matchesWorkflowHistory(row, head workflowRow) bool {
	return row.live() && row.key > 0 && row.id == head.id && row.generic == head.generic &&
		row.key < head.revision && row.generation == head.generation && row.project == head.project
}

func (r *WorkflowsRepo) workflowHistoryHead(ctx context.Context, id string, expected *domain.WorkflowDefinition) (workflowRow, error) {
	heads, err := r.heads(ctx, id)
	if err != nil {
		return workflowRow{}, err
	}
	head := heads.effective()
	definition, err := head.definition()
	if err != nil {
		return workflowRow{}, err
	}
	if err := workflowstore.CheckSnapshot(expected, definition); err != nil {
		return workflowRow{}, err
	}
	return head, nil
}

func (r *WorkflowsRepo) checkWorkflowHistoryHead(ctx context.Context, old workflowRow, expected *domain.WorkflowDefinition) error {
	head, err := r.workflowHistoryHead(ctx, old.id, expected)
	if err != nil {
		return err
	}
	if head.generic != old.generic || head.generation != old.generation || head.revision != old.revision || head.project != old.project {
		return apperr.New(apperr.Conflict, "workflow changed during history read")
	}
	return nil
}

func (r *WorkflowsRepo) RestoreWorkflowRevision(revisionID string) (domain.WorkflowDefinition, error) {
	return r.restoreWorkflowRevision(revisionID, nil)
}

func (r *WorkflowsRepo) RestoreWorkflowRevisionForSnapshot(wf domain.WorkflowDefinition, revisionID string) (domain.WorkflowDefinition, error) {
	return r.restoreWorkflowRevision(revisionID, &wf)
}

func (r *WorkflowsRepo) restoreWorkflowRevision(revisionID string, expected *domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	notFound := apperr.New(apperr.NotFound, "revision not found")
	address, ok := parseWorkflowRevisionID(revisionID)
	if !ok || expected != nil && expected.ID != address.id {
		return domain.WorkflowDefinition{}, notFound
	}
	return mutateWorkflow(func(ctx context.Context) (domain.WorkflowDefinition, error) {
		heads, err := r.heads(ctx, address.id)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		head := heads.effective()
		if !address.visibleFrom(head) {
			return domain.WorkflowDefinition{}, notFound
		}
		old, err := head.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if err := workflowstore.CheckSnapshot(expected, old); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		saved, err := r.row(ctx, address.id, address.generic, address.revision)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if !matchesWorkflowHistory(saved, head) {
			return domain.WorkflowDefinition{}, notFound
		}
		next, err := saved.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		next.Version, next.Revision = max(next.Version, old.Version), old.Revision
		var fence *workflowRow
		if !head.generic {
			fence = &heads.generic
		}
		return r.editWorkflow(ctx, head, next, nil, false, false, fence)
	})
}
