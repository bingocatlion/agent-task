// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"gorm.io/gorm"
)

// projectArchiveCommands composes the selected SQL domains on one database
// handle. It must never send a blocker read to a separately opened store.
type projectArchiveCommands struct {
	projects  *ProjectsRepo
	runs      *RunsRepo
	issues    *IssuesRepo
	schedules *CatalogRepo
}

var _ projectstore.ArchiveCommand = (*projectArchiveCommands)(nil)

func NewSQLProjectArchive(projects *ProjectsRepo, runs *RunsRepo, issues *IssuesRepo, schedules *CatalogRepo) (projectstore.ArchiveCommand, bool) {
	if projects == nil || runs == nil || issues == nil || schedules == nil ||
		projects.DB == nil || projects.DB != runs.DB || projects.DB != issues.DB || projects.DB != schedules.DB {
		return nil, false
	}
	return &projectArchiveCommands{projects, runs, issues, schedules}, true
}

func (c *projectArchiveCommands) ArchiveProject(ctx context.Context, req projectstore.ArchiveRequest) (projectstore.ArchiveResult, error) {
	var result projectstore.ArchiveResult
	err := c.projects.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := c.projects.lockProjectInTx(tx, req.ProjectID); err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return apperr.New(apperr.NotFound, "项目不存在")
			}
			return err
		}
		project, err := c.projects.projectWithMembersInTx(tx, req.ProjectID)
		if err != nil {
			return err
		}
		if !req.MayArchiveAnyProject && (req.ActorID <= 0 || project.OwnerID != req.ActorID) {
			return apperr.New(apperr.Forbidden, "只有项目 Owner 或平台管理员可以删除或恢复项目")
		}
		if project.ArchivedAt != nil {
			return apperr.New(apperr.NotFound, "项目不存在或已删除")
		}
		result.Project = project
		work, err := c.archiveWork(tx, project.ID)
		if err != nil {
			return fmt.Errorf("%w: %w", projectstore.ErrArchiveWorkUnavailable, err)
		}
		result.Work = work
		if work.BlocksArchive() {
			return nil
		}
		at := req.At.UTC()
		updated, err := c.projects.setProjectArchivedInTx(tx, project.ID, &at, req.ActorID)
		if err != nil {
			return err
		}
		result.Project.ArchivedAt, result.Project.ArchivedBy = &at, req.ActorID
		result.Project.UpdatedAt = updated
		return nil
	}, c.projects.admissionTxOptions()...)
	return result, err
}

func (c *projectArchiveCommands) archiveWork(tx *gorm.DB, projectID string) (projectstore.ArchiveWork, error) {
	var work projectstore.ArchiveWork
	runs, err := c.runs.projectArchiveRunCandidates(tx, projectID)
	if err != nil {
		return work, err
	}
	seen := make(map[string]bool)
	var issueIDs []string
	for _, run := range runs {
		issueID := run.ExecutionContext.IssueID
		if domain.RunProjectID(run, "") == "" && issueID != "" && !seen[issueID] {
			seen[issueID] = true
			issueIDs = append(issueIDs, issueID)
		}
	}
	issueProjects, err := c.issues.issueProjectIDs(tx, issueIDs)
	if err != nil {
		return work, err
	}
	for _, run := range runs {
		if domain.RunProjectID(run, issueProjects[run.ExecutionContext.IssueID]) == projectID {
			work.UnfinishedRuns++
		}
	}
	work.IssueReservations, err = c.issues.projectIssueDispatchReservations(tx, projectID)
	if err != nil {
		return work, err
	}
	work.EnabledScheduleNames, work.RunningSchedules, err = c.schedules.projectArchiveScheduledWork(tx, projectID)
	return work, err
}

// lockProjectForWork holds the same row through the caller's work commit.
// Older rows with no project keep their previous compatibility behavior.
func (d *deps) lockProjectForWork(tx *gorm.DB, projectID string) error {
	_, err := readLockedProjectForWork(d.locking(tx), projectID)
	return err
}

// readLockedProjectForWork uses the caller's transaction and locking mode.
// A shared lock protects a dependent write against project archive or deletion.
func readLockedProjectForWork(query *gorm.DB, projectID string) (bool, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return false, nil
	}
	var row projectRow
	err := query.Select("id", "payload").Where("id = ?", projectID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var project domain.Project
	if err := jsonUnmarshal(row.Payload, &project); err != nil {
		return false, err
	}
	if project.ArchivedAt != nil {
		return false, projectstore.ErrProjectArchived
	}
	return row.ID == projectID, nil
}

// A native family API validates the project under a shared lock because its
// dispatch role has no mutations on the project catalog.
func (r *RunsRepo) lockRunDispatchProject(tx *gorm.DB, project string) error {
	native := r.nativeFamilyAPI
	if native == nil {
		return r.lockProjectForWork(tx, project)
	}
	if project != native.proof.ProjectID {
		return executionstorage.ErrMongoMySQLNativeFamilyAPIAuthority
	}
	if _, err := native.checkPublicationBinding(tx.Statement.Context, tx); err != nil {
		return err
	}
	found, err := readLockedProjectForWork(mysqlNativeFamilyReadLock(tx), project)
	if err != nil {
		return err
	}
	if !found {
		return gorm.ErrRecordNotFound
	}
	return nil
}
