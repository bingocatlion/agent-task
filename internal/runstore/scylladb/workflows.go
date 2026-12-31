// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	workflowTable       = "mantis_execution_workflows"
	workflowBucketTable = "mantis_execution_workflows_by_bucket"
	workflowBucketCount = 32
	workflowTimeout     = 15 * time.Second
	workflowReadPage    = 32
	workflowMaxRetries  = 8
	workflowMaxPayload  = 4 << 20
	workflowReadWorkers = 8
)

var (
	_ workflowstore.Store         = (*WorkflowsRepo)(nil)
	_ workflowstore.ContextReader = (*WorkflowsRepo)(nil)
	_ workflowstore.Templates     = (*WorkflowsRepo)(nil)
	_ workflowstore.BundleReader  = (*WorkflowsRepo)(nil)
	_ workflowstore.SnapshotStore = (*WorkflowsRepo)(nil)

	ErrWorkflowCommitUnknown = errors.New("ScyllaDB workflow mutation could not be confirmed")
	errWorkflowRowInvalid    = errors.New("invalid ScyllaDB workflow catalog record")
	errWorkflowRetry         = errors.New("ScyllaDB workflow head changed")
)

type WorkflowsRepo struct {
	session        *gocql.Session
	authority      string
	candidates     string
	lookups        workflowstore.Lookups
	references     workflowReferenceFence
	currentReads   closedReadCohort[string, workflowHeads]
	referenceReads closedReadCohort[string, workflowAuthorityRows]
}

func OpenWorkflowsRepo(ctx context.Context, session *gocql.Session, keyspace string, lookups workflowstore.Lookups) (*WorkflowsRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 4 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution workflow catalog requires explicit upgrade")
	}
	repo := &WorkflowsRepo{session: session, authority: qualifiedTable(keyspace, workflowTable),
		candidates: qualifiedTable(keyspace, workflowBucketTable), lookups: lookups,
		currentReads:   closedReadCohort[string, workflowHeads]{serializePerKey: true},
		referenceReads: closedReadCohort[string, workflowAuthorityRows]{serializePerKey: true}}
	if hasWorkflowReferenceCatalogRelease(audit.History[audit.Version-1]) {
		repo.references = workflowReferenceFence{session: session, table: qualifiedTable(keyspace, workflowReferenceFenceTable)}
	}
	return repo, nil
}

type workflowRow struct {
	id         string
	generic    bool
	key        int
	version    int64
	generation int64
	revision   int
	project    string
	deleted    bool
	op         gocql.UUID
	updatedNS  int64
	payload    []byte
}

func (row workflowRow) exists() bool { return row.version != 0 }
func (row workflowRow) live() bool   { return row.exists() && !row.deleted }

func (row workflowRow) check() error {
	if !validProjectID(row.id) || row.version <= 0 || row.op == (gocql.UUID{}) ||
		row.key < 0 || row.generation < 0 || row.revision < 0 || len(row.payload) > workflowMaxPayload {
		return errWorkflowRowInvalid
	}
	if row.generation == 0 {
		if row.generic && row.deleted && row.key == 0 && row.revision == 0 && row.project == "" && len(row.payload) == 0 {
			return nil
		}
		return errWorkflowRowInvalid
	}
	if row.revision == 0 || row.project != "" && (row.generic || !validProjectID(row.project)) ||
		row.deleted != (len(row.payload) == 0) || row.deleted && (row.generic || row.key != 0) ||
		row.key > 0 && row.key != row.revision {
		return errWorkflowRowInvalid
	}
	return nil
}

func (row workflowRow) definition() (domain.WorkflowDefinition, error) {
	if !row.live() {
		return domain.WorkflowDefinition{}, workflowNotFound()
	}
	if row.generic && row.key == 0 {
		template, err := row.template()
		return template.Workflow, err
	}
	var wf domain.WorkflowDefinition
	if err := json.Unmarshal(row.payload, &wf); err != nil || !row.validDefinition(wf) {
		return domain.WorkflowDefinition{}, errWorkflowRowInvalid
	}
	return wf, nil
}

func (row workflowRow) template() (workflowstore.GenericTemplate, error) {
	if !row.live() || !row.generic || row.key != 0 {
		return workflowstore.GenericTemplate{}, workflowNotFound()
	}
	var template workflowstore.GenericTemplate
	if err := json.Unmarshal(row.payload, &template); err != nil || !row.validDefinition(template.Workflow) {
		return workflowstore.GenericTemplate{}, errWorkflowRowInvalid
	}
	return template, nil
}

func (row workflowRow) validDefinition(wf domain.WorkflowDefinition) bool {
	return wf.ID == row.id && wf.Generic == row.generic && wf.ProjectID == row.project &&
		wf.Revision == row.revision && (!row.generic || !wf.Shared)
}

const workflowColumns = "row_version,generation,revision,project_id,deleted,operation_id,updated_ns,payload"

func (r *WorkflowsRepo) row(ctx context.Context, id string, generic bool, key int) (workflowRow, error) {
	row := workflowRow{id: id, generic: generic, key: key}
	consistency := gocql.LocalQuorum
	if key == 0 {
		consistency = gocql.LocalSerial
	}
	err := r.session.Query("SELECT "+workflowColumns+" FROM "+r.authority+
		" WHERE workflow_id=? AND generic=? AND revision_key=?", id, generic, key).
		WithContext(ctx).Consistency(consistency).Idempotent(true).
		Scan(&row.version, &row.generation, &row.revision, &row.project, &row.deleted,
			&row.op, &row.updatedNS, &row.payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil {
		return workflowRow{}, err
	}
	return row, row.check()
}

type workflowHeads struct {
	regular workflowRow
	generic workflowRow
}

func (h workflowHeads) effective() workflowRow {
	if h.generic.live() {
		return h.generic
	}
	return h.regular
}

type workflowAuthorityRows struct {
	heads    workflowHeads
	deletion *workflowRow
}

func (r *WorkflowsRepo) heads(ctx context.Context, id string) (workflowHeads, error) {
	rows, err := r.readAuthorityRows(ctx, id, false)
	return rows.heads, err
}

func (r *WorkflowsRepo) referenceAuthority(ctx context.Context, id string) (workflowAuthorityRows, error) {
	return r.readAuthorityRows(ctx, id, true)
}

func (r *WorkflowsRepo) readAuthorityRows(ctx context.Context, id string, includeDeletion bool) (workflowAuthorityRows, error) {
	rows := workflowAuthorityRows{heads: workflowHeads{
		regular: workflowRow{id: id}, generic: workflowRow{id: id, generic: true},
	}}
	stmt := "SELECT generic,revision_key," + workflowColumns + " FROM " + r.authority +
		" WHERE workflow_id=? AND (generic,revision_key) IN ((true,0),(false,0)"
	args := []any{id}
	if includeDeletion {
		stmt += ",(false,?)"
		args = append(args, workflowDeleteControlKey)
	}
	iter := r.session.Query(stmt+")", args...).WithContext(ctx).Consistency(gocql.LocalSerial).Idempotent(true).Iter()
	for {
		row := workflowRow{id: id}
		if !iter.Scan(&row.generic, &row.key, &row.version, &row.generation, &row.revision, &row.project,
			&row.deleted, &row.op, &row.updatedNS, &row.payload) {
			break
		}
		if includeDeletion && row.key == workflowDeleteControlKey && !row.generic {
			rows.deletion = &row
			continue
		}
		if row.key != 0 {
			return workflowAuthorityRows{}, errors.Join(errWorkflowRowInvalid, iter.Close())
		}
		if err := row.check(); err != nil {
			return workflowAuthorityRows{}, errors.Join(err, iter.Close())
		}
		if row.generic {
			rows.heads.generic = row
		} else {
			rows.heads.regular = row
		}
	}
	return rows, iter.Close()
}

func workflowCatalogBucket(id string) int {
	digest := sha256.Sum256([]byte(id))
	return int(digest[0]) % workflowBucketCount
}

func (r *WorkflowsRepo) stageWorkflow(ctx context.Context, row workflowRow) error {
	stmt := "INSERT INTO " + r.candidates + " (bucket,workflow_id,generic) VALUES (?,?,?)"
	return r.session.Query(stmt, workflowCatalogBucket(row.id), row.id, row.generic).
		WithContext(ctx).Consistency(gocql.LocalQuorum).Idempotent(true).Exec()
}

type workflowCandidate struct {
	id      string
	generic bool
}

func (r *WorkflowsRepo) workflowCandidates(ctx context.Context, genericOnly bool) ([]workflowCandidate, error) {
	var candidates [workflowBucketCount][]workflowCandidate
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(workflowReadWorkers)
	for bucket := 0; bucket < workflowBucketCount; bucket++ {
		group.Go(func() error {
			stmt := "SELECT workflow_id,generic FROM " + r.candidates + " WHERE bucket=?"
			iter := r.session.Query(stmt, bucket).WithContext(ctx).Consistency(gocql.LocalQuorum).
				Idempotent(true).PageSize(workflowReadPage).Iter()
			var candidate workflowCandidate
			for iter.Scan(&candidate.id, &candidate.generic) {
				if (!genericOnly || candidate.generic) && validProjectID(candidate.id) && workflowCatalogBucket(candidate.id) == bucket {
					candidates[bucket] = append(candidates[bucket], candidate)
				}
			}
			return iter.Close()
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	var out []workflowCandidate
	for _, bucket := range candidates {
		out = append(out, bucket...)
	}
	return out, nil
}

func (r *WorkflowsRepo) workflowCatalog(genericOnly bool) ([]workflowRow, error) {
	return r.workflowCatalogContext(context.Background(), genericOnly)
}

func (r *WorkflowsRepo) workflowCatalogContext(ctx context.Context, genericOnly bool) ([]workflowRow, error) {
	ctx, cancel := context.WithTimeout(ctx, workflowTimeout)
	defer cancel()
	candidates, err := r.workflowCandidates(ctx, genericOnly)
	if err != nil {
		return nil, err
	}
	if !genericOnly {
		seen := make(map[string]bool, len(candidates))
		unique := candidates[:0]
		for _, candidate := range candidates {
			if !seen[candidate.id] {
				unique = append(unique, candidate)
				seen[candidate.id] = true
			}
		}
		candidates = unique
	}
	rows := make([]workflowRow, len(candidates))
	group, reads := errgroup.WithContext(ctx)
	group.SetLimit(workflowReadWorkers)
	for index, candidate := range candidates {
		if reads.Err() != nil {
			break
		}
		group.Go(func() error {
			if genericOnly {
				row, err := r.row(reads, candidate.id, true, 0)
				rows[index] = row
				return err
			}
			heads, err := r.heads(reads, candidate.id)
			rows[index] = heads.effective()
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return rows, ctx.Err()
}

func (r *WorkflowsRepo) Workflows() []domain.WorkflowDefinition {
	defs, err := r.WorkflowsContext(context.Background())
	if err != nil {
		return []domain.WorkflowDefinition{}
	}
	return defs
}

// WorkflowsContext distinguishes an unavailable catalog from a genuinely
// empty one when deciding which workflows are visible in execution reports.
func (r *WorkflowsRepo) WorkflowsContext(ctx context.Context) ([]domain.WorkflowDefinition, error) {
	rows, err := r.workflowCatalogContext(ctx, false)
	if err != nil {
		return nil, err
	}
	var ordinary, generic []domain.WorkflowDefinition
	for _, row := range rows {
		if !row.live() {
			continue
		}
		wf, err := row.definition()
		if err != nil {
			return nil, err
		}
		if row.generic {
			generic = append(generic, wf)
		} else {
			ordinary = append(ordinary, wf)
		}
	}
	slices.SortFunc(ordinary, func(a, b domain.WorkflowDefinition) int {
		return cmp.Or(b.UpdatedAt.Compare(a.UpdatedAt), cmp.Compare(b.ID, a.ID))
	})
	slices.SortFunc(generic, func(a, b domain.WorkflowDefinition) int { return cmp.Compare(a.ID, b.ID) })
	return append(append([]domain.WorkflowDefinition{}, ordinary...), generic...), nil
}

func (r *WorkflowsRepo) Workflow(id string) (domain.WorkflowDefinition, bool) {
	wf, found, _ := r.WorkflowContext(context.Background(), id)
	return wf, found
}

func (r *WorkflowsRepo) WorkflowContext(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, workflowTimeout)
	defer cancel()
	id = strings.TrimSpace(id)
	if !validProjectID(id) {
		return domain.WorkflowDefinition{}, false, nil
	}
	heads, err := r.currentReads.Do(ctx, id, r.heads)
	if err != nil {
		return domain.WorkflowDefinition{}, false, err
	}
	// The cohort shares only the raw rows. Each definition is decoded afresh,
	// so edits to nested workflow data cannot affect another caller.
	effective := heads.effective()
	if !effective.live() {
		return domain.WorkflowDefinition{}, false, nil
	}
	wf, err := effective.definition()
	return wf, err == nil, err
}

func (r *WorkflowsRepo) GenericWorkflowByID(id string) (domain.WorkflowDefinition, bool) {
	template, ok := r.GenericTemplateByWorkflow(id)
	return template.Workflow, ok
}

func (r *WorkflowsRepo) GenericTemplateByWorkflow(id string) (workflowstore.GenericTemplate, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), workflowTimeout)
	defer cancel()
	id = strings.TrimSpace(id)
	if !validProjectID(id) {
		return workflowstore.GenericTemplate{}, false
	}
	row, err := r.row(ctx, id, true, 0)
	if err != nil {
		return workflowstore.GenericTemplate{}, false
	}
	template, err := row.template()
	return template, err == nil
}

func (r *WorkflowsRepo) GenericTemplates() []workflowstore.GenericTemplate {
	rows, err := r.workflowCatalog(true)
	if err != nil {
		return []workflowstore.GenericTemplate{}
	}
	out := []workflowstore.GenericTemplate{}
	for _, row := range rows {
		if !row.live() {
			continue
		}
		template, err := row.template()
		if err != nil {
			return []workflowstore.GenericTemplate{}
		}
		out = append(out, template)
	}
	slices.SortFunc(out, func(a, b workflowstore.GenericTemplate) int { return cmp.Compare(a.Workflow.ID, b.Workflow.ID) })
	return out
}

func workflowNotFound() error { return apperr.New(apperr.NotFound, "workflow not found") }
