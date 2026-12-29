// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const maxRepositoryCatalogPayload = 4 << 20

var _ repositorystore.Store = (*RepositoriesRepo)(nil)

type RepositoriesRepo struct {
	session   *gocql.Session
	directory string
	projects  *ProjectsRepo
}

func OpenRepositoriesRepo(ctx context.Context, session *gocql.Session, keyspace string, projects *ProjectsRepo) (*RepositoriesRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 6 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution repository catalog requires explicit upgrade")
	}
	directory := qualifiedTable(keyspace, repositoryDirectoryTable)
	if projects == nil || projects.session != session || projects.projects != qualifiedTable(keyspace, projectTable) ||
		projects.repositoryDirectory != directory {
		return nil, errors.New("ScyllaDB repository catalog requires project authority from the same execution keyspace")
	}
	return &RepositoriesRepo{session: session, directory: directory, projects: projects}, nil
}

type repositoryCatalogEntry struct {
	Definition domain.Repository `json:"definition"`
	Scope      gocql.UUID        `json:"scope"`
	Deleted    bool              `json:"deleted,omitempty"`
}

type repositoryCatalog map[string]repositoryCatalogEntry

func readRepositoryCatalog(project projectRecord) (repositoryCatalog, error) {
	data := project.repositories
	catalog := make(repositoryCatalog)
	if len(data) == 0 {
		return catalog, nil
	}
	if len(data) > maxRepositoryCatalogPayload || json.Unmarshal(data, &catalog) != nil || catalog == nil {
		return nil, errors.New("invalid ScyllaDB execution project repository catalog")
	}
	for id, entry := range catalog {
		if !validProjectID(id) || entry.Definition.ID != id || entry.Definition.ProjectID != project.id ||
			entry.Scope == (gocql.UUID{}) || entry.Definition.CreatedAt.IsZero() ||
			entry.Definition.UpdatedAt.Before(entry.Definition.CreatedAt) {
			return nil, errors.New("invalid ScyllaDB execution repository scope")
		}
	}
	return catalog, nil
}

func repositoryEntry(catalog repositoryCatalog, head repositoryDirectoryRow) (domain.Repository, bool) {
	entry, found := catalog[head.id]
	if head.phase != repositoryHeadActive || !found || entry.Deleted ||
		entry.Scope != head.scope || entry.Definition.ProjectID != head.projectID {
		return domain.Repository{}, false
	}
	return entry.Definition, true
}

func (r *RepositoriesRepo) readRepositoryProject(ctx context.Context, id string) (projectRecord, bool, error) {
	return r.projects.readRecordWith(ctx, id, projectRepositoriesColumn|projectRepositoryTransferColumn|projectSettingsColumn)
}

func repositoryProjectActor(project projectRecord, actor repositorystore.Actor) error {
	if !actor.Manages(project.membership()) {
		return apperr.New(apperr.Forbidden, "项目已归档或当前账户无权管理仓库")
	}
	return nil
}

func (r *RepositoriesRepo) Repository(id string) (domain.Repository, bool) {
	repo, found, err := r.FindRepository(context.Background(), id)
	return repo, found && err == nil
}

func (r *RepositoriesRepo) FindRepository(ctx context.Context, id string) (domain.Repository, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	return r.readRepository(ctx, id)
}

func (r *RepositoriesRepo) readRepository(ctx context.Context, id string) (domain.Repository, bool, error) {
	head, found, err := r.currentRepositoryDirectory(ctx, id)
	if err != nil || !found || head.phase != repositoryHeadActive {
		return domain.Repository{}, false, err
	}
	project, found, err := r.projects.readRecordWith(ctx, head.projectID, projectRepositoriesColumn)
	if err != nil || !found {
		return domain.Repository{}, false, err
	}
	catalog, err := readRepositoryCatalog(project)
	if err != nil {
		return domain.Repository{}, false, err
	}
	entry, found := repositoryEntry(catalog, head)
	if !found {
		return domain.Repository{}, false, nil
	}
	checked, found, err := r.currentRepositoryDirectory(ctx, id)
	if err != nil || !found || !sameRepositoryDirectoryScope(checked, head) {
		return domain.Repository{}, false, err
	}
	return domain.PublicRepository(entry), true, nil
}

func sameRepositoryDirectoryScope(a, b repositoryDirectoryRow) bool {
	return a.id == b.id && a.phase == b.phase && a.projectID == b.projectID && a.scope == b.scope
}

func (r *RepositoriesRepo) Repositories() []domain.Repository {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	out := []domain.Repository{}
	err := r.projects.walkProjectIDs(ctx, func(ids []string) error {
		perProject := make([][]domain.Repository, len(ids))
		group, reads := errgroup.WithContext(ctx)
		group.SetLimit(projectReadParallelism)
		for i, id := range ids {
			group.Go(func() error {
				repos, err := r.readProjectRepositories(reads, id)
				perProject[i] = repos
				return err
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
		for _, repos := range perProject {
			out = append(out, repos...)
		}
		return nil
	})
	if err != nil {
		return []domain.Repository{}
	}
	// A move can separate the two project reads in a catalog page. Recheck
	// duplicate IDs against directory authority, never return both scopes.
	unique := make(map[string]domain.Repository, len(out))
	duplicates := make(map[string]bool)
	for _, repo := range out {
		if _, seen := unique[repo.ID]; seen {
			duplicates[repo.ID] = true
		}
		unique[repo.ID] = repo
	}
	for id := range duplicates {
		current, found, err := r.readRepository(ctx, id)
		if err != nil {
			return []domain.Repository{}
		}
		if found {
			unique[id] = current
		} else {
			delete(unique, id)
		}
	}
	list := out[:0]
	for _, repo := range unique {
		list = append(list, repo)
	}
	slices.SortFunc(list, func(a, b domain.Repository) int {
		return cmp.Or(cmp.Compare(a.ProjectID, b.ProjectID), cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return list
}

func (r *RepositoriesRepo) readProjectRepositories(ctx context.Context, id string) ([]domain.Repository, error) {
	project, found, err := r.projects.readRecordWith(ctx, id, projectRepositoriesColumn)
	if err != nil || !found {
		return nil, err
	}
	entries, err := readRepositoryCatalog(project)
	if err != nil {
		return nil, err
	}
	var list []domain.Repository
	for id, entry := range entries {
		if entry.Deleted {
			continue
		}
		head, found, err := r.currentRepositoryDirectory(ctx, id)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if current, found := repositoryEntry(entries, head); found {
			list = append(list, domain.PublicRepository(current))
		}
	}
	return list, nil
}

func (r *RepositoriesRepo) DefaultRepository(ctx context.Context, projectID string) (domain.Repository, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	row, found, err := r.projects.readRecordWith(ctx, projectID, projectRepositoriesColumn|projectSettingsColumn)
	if err != nil || !found || !row.archived.IsZero() {
		return domain.Repository{}, false, err
	}
	project, err := row.fullProject()
	if err != nil {
		return domain.Repository{}, false, err
	}
	id := strings.TrimSpace(project.DefaultRepositoryID)
	if id == "" {
		return domain.Repository{}, false, nil
	}
	catalog, err := readRepositoryCatalog(row)
	if err != nil {
		return domain.Repository{}, false, err
	}
	head, found, err := r.currentRepositoryDirectory(ctx, id)
	if err != nil || !found || head.projectID != projectID {
		return domain.Repository{}, false, err
	}
	entry, found := repositoryEntry(catalog, head)
	if !found {
		return domain.Repository{}, false, nil
	}
	return domain.PublicRepository(entry), true, nil
}
