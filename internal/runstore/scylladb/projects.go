// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	projectTable             = "mantis_execution_projects"
	projectCandidateTable    = "mantis_execution_projects_by_user"
	projectResourceIDsTable  = "mantis_execution_project_resource_ids"
	repositoryDirectoryTable = "mantis_execution_repository_directory"
	projectReadParallelism   = 8
	projectPageSize          = 128
	projectTimeout           = 12 * time.Second
)

var _ projectstore.AuthorizationReader = (*ProjectsRepo)(nil)
var _ projectstore.BusinessDomains = (*ProjectsRepo)(nil)

// ProjectsRepo owns stored project authority and its current membership. Its
// per-user index is a set of lookup candidates, never a source of permission.
type ProjectsRepo struct {
	session             *gocql.Session
	projects            string
	candidates          string
	resourceIDs         string
	repositoryDirectory string
	workerClaims        workerClaimAuthority
	businessAssignments *BusinessDomainAssignmentsRepo
	reportCatalog       *businessReportProjectIndex
	reportIssues        *businessReportIssueIndex
	reportRuns          *businessReportRunIndex
	insightSources      *insightProjectSourceIndex
	insightManagement   *insightManagementAuthority
	membershipReads     closedReadCohort[string, projectRecordRead]
	projectReads        closedReadCohort[string, projectRecordRead]
	dispatchReads       closedReadCohort[string, projectRecordRead]
}

func OpenProjectsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*ProjectsRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution project catalog requires explicit upgrade")
	}
	repo := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable),
		candidates: qualifiedTable(keyspace, projectCandidateTable), resourceIDs: qualifiedTable(keyspace, projectResourceIDsTable),
		repositoryDirectory: qualifiedTable(keyspace, repositoryDirectoryTable),
		workerClaims:        newWorkerClaimAuthority(session, keyspace, audit.Version),
		dispatchReads:       closedReadCohort[string, projectRecordRead]{serializePerKey: true}}
	if audit.Version > 0 && audit.Version == len(audit.History) {
		last := audit.History[audit.Version-1]
		if isBusinessDomainAssignmentCatalogRelease(last) || hasBusinessReportProjectCatalogRelease(last) {
			repo.businessAssignments, err = OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
			if err != nil {
				return nil, err
			}
		}
		if hasBusinessReportProjectCatalogRelease(last) {
			repo.reportCatalog = newBusinessReportProjectIndex(session, keyspace)
		}
		if hasBusinessReportIssueCatalogRelease(last) {
			repo.reportIssues = newBusinessReportIssueIndex(session, keyspace)
		}
		if hasBusinessReportRunCatalogRelease(last) {
			repo.reportRuns = newBusinessReportRunIndex(session, keyspace)
		}
		if hasInsightProjectHistoryCatalogRelease(last) {
			repo.insightSources = newInsightProjectSourceIndex(session, keyspace)
		}
		if hasInsightManagementCatalogRelease(last) {
			repo.insightManagement = newInsightManagementAuthority(session, keyspace)
		}
	}
	return repo, nil
}

type projectRecord struct {
	id                 string
	ownerID            int64
	members            []domain.ProjectMember
	rosterVersion      int64
	version            int64
	operation          gocql.UUID
	archived           time.Time
	archivedBy         int64
	created            time.Time
	updated            time.Time
	settings           []byte
	joinRequests       []byte
	credentialMetadata []byte
	credentialValues   []byte
	repositories       []byte
	repositoryTransfer string
	workerClaim        []byte
}

func validProjectID(id string) bool {
	return id != "" && len(id) <= 191 && strings.TrimSpace(id) == id && utf8.ValidString(id) && strings.IndexByte(id, 0) < 0
}

func (row projectRecord) membership() domain.Project {
	var archivedAt *time.Time
	if !row.archived.IsZero() {
		at := row.archived.UTC()
		archivedAt = &at
	}
	return domain.Project{ID: row.id, OwnerID: row.ownerID, Members: row.members, ArchivedAt: archivedAt, ArchivedBy: row.archivedBy,
		MembersVersion: fmt.Sprintf("%d-%s", row.rosterVersion, projectstore.MembersVersion(row.ownerID, row.members))}
}

func (row projectRecord) fullProject() (domain.Project, error) {
	var project domain.Project
	if err := json.Unmarshal(row.settings, &project); err != nil || project.ID != row.id {
		return domain.Project{}, errors.New("invalid ScyllaDB execution project settings")
	}
	authority := row.membership()
	project.OwnerID, project.Members, project.MembersVersion = authority.OwnerID, authority.Members, authority.MembersVersion
	project.ArchivedAt, project.ArchivedBy = authority.ArchivedAt, authority.ArchivedBy
	project.CreatedAt, project.UpdatedAt = row.created.UTC(), row.updated.UTC()
	project.Restricted = false
	return project, nil
}

func normalizeProjectMembers(members []domain.ProjectMember) ([]domain.ProjectMember, error) {
	if members == nil {
		return nil, nil
	}
	byUser := make(map[int64]string, len(members))
	for _, member := range members {
		if member.UserID <= 0 {
			continue
		}
		role, valid := domain.NormalizeProjectMemberRole(member.Role)
		if !valid {
			return nil, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
		}
		byUser[member.UserID] = role
	}
	ordered := make([]domain.ProjectMember, 0, len(byUser))
	for user, role := range byUser {
		ordered = append(ordered, domain.ProjectMember{UserID: user, Role: role})
	}
	slices.SortFunc(ordered, func(a, b domain.ProjectMember) int { return cmp.Compare(a.UserID, b.UserID) })
	return ordered, nil
}

type projectColumns uint8

const (
	projectSettingsColumn projectColumns = 1 << iota
	projectJoinRequestsColumn
	projectCredentialMetadataColumn
	projectCredentialValuesColumn
	projectRepositoriesColumn
	projectRepositoryTransferColumn
	projectWorkerClaimGuardColumn
)

func (r *ProjectsRepo) readRecord(ctx context.Context, id string, settings bool) (projectRecord, bool, error) {
	var columns projectColumns
	if settings {
		columns = projectSettingsColumn
	}
	return r.readRecordWith(ctx, id, columns)
}

func (r *ProjectsRepo) readRecordWith(ctx context.Context, id string, columns projectColumns) (projectRecord, bool, error) {
	if !validProjectID(id) {
		return projectRecord{}, false, nil
	}
	var row projectRecord
	var raw []byte
	fields := "project_id, owner_user_id, members, roster_version, project_version, operation_id, archived_at, archived_by, created_at, updated_at"
	dest := []any{&row.id, &row.ownerID, &raw, &row.rosterVersion, &row.version, &row.operation, &row.archived, &row.archivedBy, &row.created, &row.updated}
	if columns&projectSettingsColumn != 0 {
		fields += ", settings"
		dest = append(dest, &row.settings)
	}
	if columns&projectJoinRequestsColumn != 0 {
		fields += ", join_requests"
		dest = append(dest, &row.joinRequests)
	}
	if columns&projectCredentialMetadataColumn != 0 {
		fields += ", credential_metadata"
		dest = append(dest, &row.credentialMetadata)
	}
	if columns&projectCredentialValuesColumn != 0 {
		fields += ", credential_values"
		dest = append(dest, &row.credentialValues)
	}
	if columns&projectRepositoriesColumn != 0 {
		fields += ", repositories"
		dest = append(dest, &row.repositories)
	}
	if columns&projectRepositoryTransferColumn != 0 {
		fields += ", repository_transfer"
		dest = append(dest, &row.repositoryTransfer)
	}
	if columns&projectWorkerClaimGuardColumn != 0 {
		fields += ", worker_claim_guard"
		dest = append(dest, &row.workerClaim)
	}
	query := "SELECT " + fields + " FROM " + r.projects + " WHERE project_id = ?"
	err := r.session.QueryWithContext(ctx, query, id).Consistency(gocql.LocalSerial).Scan(dest...)
	if errors.Is(err, gocql.ErrNotFound) {
		return projectRecord{}, false, nil
	}
	if err != nil {
		return projectRecord{}, false, catalogFailure(ctx, "could not read ScyllaDB execution project authority")
	}
	if row.id != id || row.ownerID <= 0 || row.rosterVersion <= 0 || row.version < row.rosterVersion || row.operation == (gocql.UUID{}) ||
		row.created.IsZero() || row.updated.IsZero() || row.archived.IsZero() != (row.archivedBy == 0) || row.archivedBy < 0 ||
		json.Unmarshal(raw, &row.members) != nil || row.members == nil {
		return projectRecord{}, false, errors.New("inconsistent ScyllaDB execution project authority")
	}
	for i, member := range row.members {
		role, valid := domain.NormalizeProjectMemberRole(member.Role)
		if !valid || role != member.Role || member.UserID <= 0 || i > 0 && member.UserID <= row.members[i-1].UserID {
			return projectRecord{}, false, errors.New("invalid ScyllaDB execution project roster")
		}
	}
	return row, true, nil
}

func (r *ProjectsRepo) ReadProject(ctx context.Context, id string) (domain.Project, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	row, found, err := r.readRecordWith(ctx, id, r.projectReadColumns())
	if !found || err != nil {
		return domain.Project{}, false, err
	}
	project, err := r.visibleProject(ctx, row)
	return project, err == nil, err
}

func (r *ProjectsRepo) Project(id string) (domain.Project, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	row, found, err := r.readProjectCohort(ctx, id, &r.projectReads, r.projectReadColumns())
	if !found || err != nil {
		return domain.Project{}, false
	}
	// Decode settings independently. A pending repository transfer also needs
	// its own current directory read in visibleProject.
	project, err := r.visibleProject(ctx, row)
	return project, err == nil
}

// DispatchProjectSnapshot holds the authoritative project row read for a
// fixed dispatch. Settings are decoded only after a dispatch-key miss.
type DispatchProjectSnapshot struct {
	repo *ProjectsRepo
	row  projectRecord
}

func (r *ProjectsRepo) ReadDispatchProject(ctx context.Context, id string) (*DispatchProjectSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	row, found, err := r.readDispatchProjectRecord(ctx, id)
	if err != nil || !found {
		return nil, err
	}
	return &DispatchProjectSnapshot{repo: r, row: row}, nil
}

// The writer snapshot and admission's revision check use the same CQL
// projection. Each caller must join before that cohort starts its read.
func (r *ProjectsRepo) readDispatchProjectRecord(ctx context.Context, id string) (projectRecord, bool, error) {
	return r.readProjectCohort(ctx, id, &r.dispatchReads, r.projectReadColumns())
}

func (s *DispatchProjectSnapshot) Membership() domain.Project {
	project := s.row.membership()
	project.Members = slices.Clone(project.Members)
	return project
}

func (s *DispatchProjectSnapshot) Settings(ctx context.Context) (domain.Project, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	// visibleProject still checks the live directory during a repository move.
	return s.repo.visibleProject(ctx, s.row)
}

func (r *ProjectsRepo) ProjectMembership(id string) (domain.Project, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	return r.readMembershipCohort(ctx, id)
}

func (r *ProjectsRepo) readMembershipCohort(ctx context.Context, id string) (domain.Project, bool, error) {
	row, found, err := r.readProjectCohort(ctx, id, &r.membershipReads, 0)
	if !found || err != nil {
		return domain.Project{}, false, err
	}
	return row.membership(), true, nil
}

type projectRecordRead struct {
	row   projectRecord
	found bool
}

// Equivalent point-read projections share the raw authority read. Direct
// reads used by mutation preparation retain their own database operation.
func (r *ProjectsRepo) readProjectCohort(ctx context.Context, id string, cohort *closedReadCohort[string, projectRecordRead], columns projectColumns) (projectRecord, bool, error) {
	if !validProjectID(id) {
		return projectRecord{}, false, nil
	}
	result, err := cohort.Do(ctx, id, func(ctx context.Context, id string) (projectRecordRead, error) {
		if cohort == &r.dispatchReads {
			ctx = withDispatchSerialReplicas(ctx)
		}
		row, found, err := r.readRecordWith(ctx, id, columns)
		return projectRecordRead{row: row, found: found}, err
	})
	// Settings bytes are read-only and decoded per caller. Members are already
	// decoded, so copy the roster before building a mutable project result.
	result.row.members = slices.Clone(result.row.members)
	return result.row, result.found, err
}

func (r *ProjectsRepo) readMembership(ctx context.Context, id string) (domain.Project, bool, error) {
	row, found, err := r.readRecord(ctx, id, false)
	if !found || err != nil {
		return domain.Project{}, false, err
	}
	return row.membership(), true, nil
}

func (r *ProjectsRepo) ProjectMemberships(ids []string) (map[string]domain.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	seen := make(map[string]bool, len(ids))
	unique := make([]string, 0, len(ids))
	for _, id := range ids {
		if validProjectID(id) && !seen[id] {
			seen[id] = true
			unique = append(unique, id)
		}
	}
	return r.readMemberships(ctx, unique)
}

func (r *ProjectsRepo) readMemberships(ctx context.Context, ids []string) (map[string]domain.Project, error) {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	projects := make([]domain.Project, len(ids))
	for i, id := range ids {
		group.Go(func() error {
			project, found, err := r.readMembership(ctx, id)
			if found {
				projects[i] = project
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	result := make(map[string]domain.Project, len(projects))
	for _, project := range projects {
		if project.ID != "" {
			result[project.ID] = project
		}
	}
	return result, nil
}

func (r *ProjectsRepo) ReadableProjectIDs(userID int64) (map[string]bool, error) {
	result := make(map[string]bool)
	if userID <= 0 {
		return result, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	query := "SELECT project_id FROM " + r.candidates + " WHERE user_id = ?"
	rows := r.session.QueryWithContext(ctx, query, userID).Consistency(gocql.LocalQuorum).PageSize(projectPageSize).Iter()
	defer rows.Close()
	collect := func(ids []string) error {
		projects, err := r.readMemberships(ctx, ids)
		if err != nil {
			return err
		}
		for id, project := range projects {
			if project.ArchivedAt == nil && project.HasMember(userID) {
				result[id] = true
			}
		}
		return nil
	}
	batch := make([]string, 0, projectPageSize)
	for {
		var id string
		if !rows.Scan(&id) {
			break
		}
		batch = append(batch, id)
		if len(batch) == cap(batch) {
			if err := collect(batch); err != nil {
				return nil, err
			}
			batch = batch[:0]
		}
	}
	if err := rows.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read ScyllaDB execution project candidates")
	}
	if err := collect(batch); err != nil {
		return nil, err
	}
	return result, nil
}

func (r *ProjectsRepo) FixedReadableProjectIDs(userID int64) (map[string]bool, error) {
	return r.ReadableProjectIDs(userID)
}
