// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"agentflow/internal/accountstore"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
	"agentflow/internal/schedulestore"
	"agentflow/internal/workflowstore"
)

// RunnerBackend keeps registration, project grants and task leases together.
// The HTTP transport and the engine must use the same backend for these data.
type RunnerBackend interface {
	runnerstore.Registry
	runnerstore.TeamAccess
	runnertaskstore.Store
	DefaultRunner(userID int64) string
}

// UsesRelationalRunLifecycle reports whether the engine commits Run writes
// through the same adapter that owns the ordinary HTTP Run reads.
func (e *Engine) UsesRelationalRunLifecycle(runs *repo.RunsRepo) bool {
	if e == nil || runs == nil {
		return false
	}
	current, ok := e.runLifecycle.(*repo.RunsRepo)
	return ok && current == runs
}

// ExecutionConfiguration selects the execution catalogs independently of the
// run lifecycle. Omitted fields retain their SQL adapters.
type ExecutionConfiguration struct {
	Repositories       repositorystore.Reader
	ProjectCredentials projectcredentialstore.Store
	Projects           interface {
		Project(string) (domain.Project, bool)
	}
	Accounts interface {
		Identity(int64) (domain.User, bool, error)
	}
	Issues interface {
		Issue(string) (domain.Issue, bool)
	}
	Runners         RunnerBackend
	SharedSchedules schedulestore.SharedVersions
}

func NewWithExecutionConfiguration(s *repo.Store, sm *runtime.Manager, workflows workflowstore.Reader, assets assetstore.RuntimeReader, config ExecutionConfiguration) *Engine {
	e := NewWithExecutionCatalogs(s, sm, workflows, assets)
	e.executionConfiguration = config
	if config.Runners != nil {
		e.runnerTaskStore = config.Runners
	}
	return e
}

// ConfiguredRunnerBackend exposes an explicit override to the API transport.
func (e *Engine) ConfiguredRunnerBackend() RunnerBackend {
	return e.executionConfiguration.Runners
}

// RunnerAdmissionStorage shares the selected admission backend with the
// ordinary HTTP server. Native fixed runtimes have no flexible admission.
func (e *Engine) RunnerAdmissionStorage() runstore.Admission {
	return e.admissionStore
}

// RunnerArtifactStorage shares the execution artifact store with Runner uploads.
func (e *Engine) RunnerArtifactStorage() runstore.Artifacts {
	return e.artifacts()
}

// RunState gives the Runner claim route the workflow snapshot whose credentials
// it is about to resolve. It reads from the same lifecycle as execution.
func (e *Engine) RunState(id string) (domain.Run, bool) {
	return e.runLifecycle.RunState(id)
}

func (e *Engine) executionRunnerDirectory() RunnerBackend {
	if backend := e.ConfiguredRunnerBackend(); backend != nil {
		return backend
	}
	return e.repo.RunnersRepo
}

func (e *Engine) executionProject(id string) (domain.Project, bool) {
	if e.executionConfiguration.Projects != nil {
		return e.executionConfiguration.Projects.Project(id)
	}
	return e.repo.Project(id)
}

func (e *Engine) executionIssue(id string) (domain.Issue, bool) {
	if e.executionConfiguration.Issues != nil {
		return e.executionConfiguration.Issues.Issue(id)
	}
	if e.repo != nil {
		return e.repo.Issue(id)
	}
	return domain.Issue{}, false
}

func (e *Engine) executionUser(id int64) (domain.User, bool) {
	if id <= 0 {
		return domain.User{}, false
	}
	accounts := e.executionConfiguration.Accounts
	if accounts == nil {
		if e.repo != nil {
			return e.repo.User(id)
		}
		return domain.User{}, false
	}
	if providerAccounts, ok := accounts.(accountstore.EvaluationAccounts); ok {
		user, found, err := providerAccounts.ReadRunEvalAccount(id)
		if err == nil && found && user.ID == id {
			return user, true
		}
		return domain.User{}, false
	}
	identity, found, err := accounts.Identity(id)
	if err != nil || !found || identity.ID != id {
		return domain.User{}, false
	}
	return domain.User{ID: identity.ID, StaffID: identity.StaffID, LoginName: identity.LoginName}, true
}

func (e *Engine) executionRepositories() repositorystore.Reader {
	if e.executionConfiguration.Repositories != nil {
		return e.executionConfiguration.Repositories
	}
	return e.repo.CatalogRepo
}

func (e *Engine) executionCredentialStore() projectcredentialstore.Store {
	if e.executionConfiguration.ProjectCredentials != nil {
		return e.executionConfiguration.ProjectCredentials
	}
	return e.repo.ProjectCredentialsRepo
}

func (e *Engine) executionCredentialActor(userID int64) (projectcredentialstore.Actor, error) {
	reader := e.executionConfiguration.Accounts
	if reader == nil {
		reader = e.repo.UsersRepo
	}
	user, found, err := reader.Identity(userID)
	if err != nil {
		return projectcredentialstore.Actor{}, err
	}
	if !found || user.ID != userID || userID <= 0 {
		return projectcredentialstore.Actor{}, projectcredentialstore.ErrForbidden
	}
	allowlisted := repo.IsAllowlistedPlatformAdmin(user.LoginName)
	return projectcredentialstore.Actor{UserID: user.ID, AllowlistedAdmin: allowlisted,
		PlatformAdmin: allowlisted || domain.IsPlatformAdmin(user)}, nil
}

// ConfigureScheduleVersions pairs the API's shared schedule publications
// with the versions used while executing a run in this process.
func (e *Engine) ConfigureScheduleVersions(versions schedulestore.SharedVersions) {
	e.executionConfiguration.SharedSchedules = versions
}

func (e *Engine) sharedScheduleVersions() schedulestore.SharedVersions {
	if versions := e.executionConfiguration.SharedSchedules; versions != nil {
		return versions
	}
	return e.repo.CatalogRepo
}
