// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/spaceartifactstore"
	"agentflow/internal/spacestore"
	"agentflow/internal/spacetimelinestore"

	"github.com/gin-gonic/gin"
)

type collaborationSpaces interface {
	spacestore.Store
	spaceartifactstore.Store
	spacetimelinestore.Store
}

// Collaboration commands and joins use one database. A split configuration
// cannot use the primary room tables with a different account or project
// directory, even when IDs happen to agree.
func (d *deps) collaborationStorage() (spacestore.RoomRecords, collaborationSpaces) {
	if d == nil || d.fixedExecution || d.repo == nil {
		return nil, nil
	}
	projects, _ := d.projectAccessStore().(*repo.ProjectsRepo)
	accounts, _ := d.accountStorage().(*repo.UsersRepo)
	issues, _ := d.issueStorage().(*repo.IssuesRepo)
	runs, _ := d.runHTTPStorage().(*repo.RunsRepo)
	tokens, _ := d.apiTokenStorage().(*repo.TokensRepo)
	if projects == nil || accounts == nil || issues == nil || runs == nil ||
		tokens == nil || projects.DB != accounts.DB || projects.DB != issues.DB ||
		projects.DB != runs.DB || projects.DB != tokens.DB {
		return nil, nil
	}
	if d.engine != nil && !d.engine.UsesRelationalRunLifecycle(runs) {
		return nil, nil
	}
	if projects == d.repo.ProjectsRepo {
		return d.repo.RoomsRepo, d.repo.SpacesRepo
	}
	assets, _ := d.executionAssetCatalog().(*repo.CatalogRepo)
	workflows, _ := d.workflowCatalog().(*repo.CatalogRepo)
	sandboxes, _ := d.sandboxStorage().(*repo.CatalogRepo)
	if assets == nil || workflows == nil || sandboxes == nil ||
		projects.DB != assets.DB || projects.DB != workflows.DB || projects.DB != sandboxes.DB {
		return nil, nil
	}
	rooms, spaces := projects.CollaborationRecords()
	return rooms, spaces
}

func (d *deps) collaborationRunState(id string) (domain.Run, bool) {
	reader, ok := d.runHTTPStorage().(interface {
		ReadRunSnapshot(string) (domain.Run, error)
	})
	if !ok {
		return domain.Run{}, false
	}
	run, err := reader.ReadRunSnapshot(id)
	return run, err == nil && run.ID == id
}

func (d *deps) roomStorage() spacestore.RoomRecords {
	rooms, _ := d.collaborationStorage()
	return rooms
}

func (d *deps) requireCollaboration(c *gin.Context) {
	if d.roomStorage() == nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": spaceRegistrationFailure})
		return
	}
	c.Next()
}
