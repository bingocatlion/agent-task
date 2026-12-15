// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var _ projectstore.TeamStore = (*ProjectsRepo)(nil)

// Projects lists live authoritative project records. The project table is
// already the catalog, so projects created before v5 do not need a backfill.
func (r *ProjectsRepo) Projects() []domain.Project {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	result := []domain.Project{}
	err := r.walkProjectIDs(ctx, func(ids []string) error {
		projects := make([]domain.Project, len(ids))
		group, reads := errgroup.WithContext(ctx)
		group.SetLimit(projectReadParallelism)
		for i, id := range ids {
			group.Go(func() error {
				row, found, err := r.readRecordWith(reads, id, r.projectReadColumns())
				if err != nil || !found || !row.archived.IsZero() {
					return err
				}
				projects[i], err = r.visibleProject(reads, row)
				return err
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
		for _, project := range projects {
			if project.ID != "" {
				result = append(result, project)
			}
		}
		return nil
	})
	if err != nil {
		return []domain.Project{}
	}
	slices.SortFunc(result, func(a, b domain.Project) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return result
}

func (r *ProjectsRepo) walkProjectIDs(ctx context.Context, visit func([]string) error) error {
	query := "SELECT project_id FROM " + r.projects
	rows := r.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		PageSize(projectPageSize).Idempotent(true).Iter()
	page := make([]string, 0, projectPageSize)
	var id string
	for rows.Scan(&id) {
		if !validProjectID(id) {
			return errors.Join(errors.New("invalid ScyllaDB execution project catalog id"), rows.Close())
		}
		page = append(page, id)
		if len(page) == cap(page) {
			if err := visit(page); err != nil {
				return errors.Join(err, rows.Close())
			}
			page = page[:0]
		}
	}
	if err := rows.Close(); err != nil {
		return catalogFailure(ctx, "could not list ScyllaDB execution projects")
	}
	if len(page) == 0 {
		return nil
	}
	return visit(page)
}
