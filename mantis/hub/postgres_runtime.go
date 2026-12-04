// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

// TeamTaskRuntimeBackend provides the task transport, repository and writeback operations.
type TeamTaskRuntimeBackend interface {
	storage.RuntimeProjectViews
	storage.RuntimeTaskCommands
	storage.RuntimeRepositoryCatalog
	storage.RuntimeGraphCatalog
	Identity(context.Context) (storage.Identity, error)
	BootstrapRuntimeOwner(context.Context, string, string) error
	ReportRuntimeIdentity(context.Context, string, string, storage.RuntimePresence) (storage.RuntimeIdentityReport, error)
	CreateRuntimeProject(context.Context, storage.ProjectKey, string, string) (storage.RuntimeProject, error)
	CreateRuntimeAgent(context.Context, storage.RuntimeAgentDraft) (storage.RuntimeActor, time.Time, error)
	RevokeRuntimeAgent(context.Context, string, string, string) error
	ReadRuntimeTaskResume(context.Context, storage.TaskAccess) (storage.RuntimeTask, bool, error)
	ReadRuntimeLatestCheckpoint(context.Context, storage.TaskAccess) (storage.TaskCheckpoint, error)
	ListRuntimeCheckpointHistory(context.Context, storage.TaskAccess, int64, int) ([]storage.TaskCheckpointSummary, error)
	ImportRuntimePlan(context.Context, storage.RuntimePlanImport) ([]storage.RuntimeTask, error)
	ListRuntimePlans(context.Context, storage.ProjectKey, string, string) ([]storage.RuntimePlan, error)
	TaskClaims() storage.TaskClaims
	TaskLeases() storage.TaskLeases
	TaskReviews() storage.TaskReviews
}

// TeamRuntimeBackend provides all of the team Hub's currently published features.
type TeamRuntimeBackend interface {
	TeamTaskRuntimeBackend
	storage.RuntimeCatalog
	storage.RuntimeRuleCatalog
	storage.RuntimeRegistrations
	RunnerDispatches() storage.RunnerDispatches
}

type PostgresRuntime struct {
	schema          TeamTaskRuntimeBackend
	features        TeamRuntimeBackend
	tenant          string
	ownerCredential string
	publicURL       string
}

func (s *PostgresRuntime) documents() storage.RuntimeDocuments {
	backend, _ := s.schema.(storage.RuntimeDocuments)
	return backend
}

func (s *PostgresRuntime) memories() storage.RuntimeMemories {
	backend, _ := s.schema.(storage.RuntimeMemories)
	return backend
}

func (s *PostgresRuntime) memoryCatalog() storage.RuntimeMemoryCatalog {
	backend, _ := s.schema.(storage.RuntimeMemoryCatalog)
	return backend
}

func (s *PostgresRuntime) putDispatchBinding(ctx context.Context, actor Actor, in DispatchBinding) (DispatchBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return DispatchBinding{}, err
	}
	binding, err := normalizeDispatchBinding(in)
	if err != nil {
		return DispatchBinding{}, err
	}
	return s.runnerExecutions().PutRunnerBinding(ctx, s.projectKey(binding.Project), actor.runtimeCredential, binding)
}

func NewPostgresRuntime(ctx context.Context, schema TeamRuntimeBackend, tenant, owner, publicURL string) (*PostgresRuntime, error) {
	if !validID(tenant) || !validOwnerKey(owner) {
		return nil, errors.New("PostgreSQL serve requires MANTIS_TENANT_ID and a valid MANTIS_OWNER_TOKEN")
	}
	return NewTeamRuntime(ctx, schema, tenant, owner, publicURL)
}

// NewTeamRuntime bootstraps the tenant and shares the existing REST, MCP and Runner runtime.
func NewTeamRuntime(ctx context.Context, schema TeamRuntimeBackend, tenant, owner, publicURL string) (*PostgresRuntime, error) {
	return NewTeamTaskRuntime(ctx, schema, tenant, owner, publicURL)
}

// NewTeamTaskRuntime serves the common task contract and activates additional operations provided by the backend.
func NewTeamTaskRuntime(ctx context.Context, schema TeamTaskRuntimeBackend, tenant, owner, publicURL string) (*PostgresRuntime, error) {
	if !validID(tenant) || !validOwnerKey(owner) {
		return nil, errors.New("team Hub serve requires MANTIS_TENANT_ID and a valid MANTIS_OWNER_TOKEN")
	}
	publicURL, err := canonicalRuleBaseURL(publicURL)
	if err != nil {
		return nil, err
	}
	if err := schema.BootstrapRuntimeOwner(ctx, tenant, owner); err != nil {
		return nil, err
	}
	features, _ := schema.(TeamRuntimeBackend)
	return &PostgresRuntime{schema: schema, features: features, tenant: tenant, ownerCredential: owner, publicURL: publicURL}, nil
}

func (s *PostgresRuntime) authenticate(ctx context.Context, credential string) (Actor, error) {
	if !validOwnerKey(credential) {
		return Actor{}, fault("UNAUTHORIZED", "A valid bearer credential is required.")
	}
	stored, err := s.schema.AuthenticateRuntime(ctx, s.tenant, credential)
	return runtimeActor(stored, credential), err
}

// Discovery revalidates the current role and rule grants after transport authentication.
func (s *PostgresRuntime) discoverRuntimeRuleGrants(ctx context.Context, actor Actor) (bool, bool, error) {
	var current storage.RuntimeActor
	var draft, override bool
	var err error
	if grants := s.ruleGrants(); grants != nil {
		current, draft, override, err = grants.ReadRuntimeRuleGrantsForDiscovery(ctx, s.tenant, actor.runtimeCredential)
	} else {
		current, err = s.schema.AuthenticateRuntime(ctx, s.tenant, actor.runtimeCredential)
	}
	if err != nil {
		return false, false, err
	}
	if current.ID != actor.ID || current.Project != actor.Project || current.Scope != actor.Scope ||
		current.Owner != actor.Owner || current.Reviewer != actor.Reviewer || current.CredentialPolicy != actor.credentialPolicy {
		return false, false, fault("UNAUTHORIZED", "The Agent credential or its project role changed.")
	}
	return draft, override, nil
}

func runtimeActor(a storage.RuntimeActor, credential string) Actor {
	return Actor{ID: a.ID, Project: a.Project, Name: a.Name, Scope: a.Scope, Owner: a.Owner, Reviewer: a.Reviewer,
		runtimeCredential: credential, credentialPolicy: a.CredentialPolicy}
}

func (s *PostgresRuntime) projectKey(project string) storage.ProjectKey {
	return storage.ProjectKey{Tenant: s.tenant, Project: project}
}

func (s *PostgresRuntime) taskAccess(actor Actor, project, id string) storage.TaskAccess {
	return storage.TaskAccess{ProjectKey: s.projectKey(project), TaskID: id, Credential: actor.runtimeCredential}
}

func (s *PostgresRuntime) createProject(ctx context.Context, actor Actor, in Project) (Project, error) {
	if err := ownerOnly(actor); err != nil {
		return Project{}, err
	}
	if err := projectAccess(actor, in.ID); err != nil {
		return Project{}, err
	}
	if in.UnblockOn == "" {
		in.UnblockOn = "review"
	}
	if in.UnblockOn != "review" && in.UnblockOn != "done" {
		return Project{}, fault("VALIDATION", "Unknown dependency policy.")
	}
	_, err := s.schema.CreateRuntimeProject(ctx, s.projectKey(in.ID), actor.runtimeCredential, in.UnblockOn)
	return in, err
}

func (s *PostgresRuntime) projects(ctx context.Context, actor Actor) ([]Project, error) {
	rows, err := s.schema.RuntimeProjects(ctx, s.tenant, actor.runtimeCredential)
	out := make([]Project, 0, len(rows))
	for _, row := range rows {
		out = append(out, Project{ID: row.ID, UnblockOn: row.UnblockOn})
	}
	return out, err
}

func (s *PostgresRuntime) createAgent(ctx context.Context, actor Actor, in AgentInput) (IssuedAgent, error) {
	return s.issueRuntimeAgent(ctx, actor, in, false)
}

func (s *PostgresRuntime) createReviewer(ctx context.Context, actor Actor, in AgentInput) (IssuedAgent, error) {
	in.Scope = "read"
	return s.issueRuntimeAgent(ctx, actor, in, true)
}

func (s *PostgresRuntime) issueRuntimeAgent(ctx context.Context, actor Actor, in AgentInput, reviewer bool) (IssuedAgent, error) {
	if err := ownerOnly(actor); err != nil {
		return IssuedAgent{}, err
	}
	if !validID(in.Project) || strings.TrimSpace(in.Name) == "" || len(in.Name) > 128 || strings.ContainsRune(in.Name, 0) {
		return IssuedAgent{}, fault("VALIDATION", "A valid project and Agent name are required.")
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return IssuedAgent{}, err
	}
	token := randomID("mt_")
	issued, expires, err := s.schema.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: s.projectKey(in.Project),
		OwnerCredential: actor.runtimeCredential, Credential: token, ID: randomID("a_"), Name: in.Name, Scope: scope, Reviewer: reviewer})
	return IssuedAgent{Actor: runtimeActor(issued, ""), Token: token, Expires: expires}, err
}

func (s *PostgresRuntime) Reap(ctx context.Context) (int64, error) {
	projects, err := s.schema.RuntimeProjects(ctx, s.tenant, s.ownerCredential)
	if err != nil {
		return 0, err
	}
	var count int64
	for _, project := range projects {
		result, err := s.schema.TaskClaims().Reap(ctx, s.projectKey(project.ID), 64)
		if err != nil {
			return count, err
		}
		count += int64(result)
	}
	return count, nil
}

func (s *PostgresRuntime) getTask(ctx context.Context, actor Actor, project, id string) (TaskDetail, error) {
	if err := projectAccess(actor, project); err != nil {
		return TaskDetail{}, err
	}
	row, err := s.schema.ReadRuntimeTask(ctx, s.taskAccess(actor, project, id))
	return runtimeTaskDetail(row), err
}

func (s *PostgresRuntime) listTasks(ctx context.Context, actor Actor, in listTaskInput) ([]Task, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if in.Change != "" && !validID(in.Change) {
		return nil, fault("VALIDATION", "Provide a valid change key.")
	}
	rows, err := s.schema.ListRuntimeTasks(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.Change)
	return runtimeTasks(rows), err
}

func (s *PostgresRuntime) createTask(ctx context.Context, actor Actor, in CreateTaskInput) (Task, error) {
	batch, err := s.createTasks(ctx, actor, CreateTasksInput{Project: in.Project, Change: in.Change, RequestID: in.RequestID,
		Tasks: []BatchTaskDraft{{Ref: "task", TaskDraft: in.TaskDraft}}})
	if err != nil {
		return Task{}, err
	}
	return batch.Tasks[0].Task, nil
}

func (s *PostgresRuntime) createTasks(ctx context.Context, actor Actor, in CreateTasksInput) (CreateTasksResult, error) {
	payload, err := taskBatchPayload(actor, in)
	if err != nil {
		return CreateTasksResult{}, err
	}
	cmd := runtimeTaskBatch(s.taskAccess(actor, in.Project, ""), in, payload)
	rows, err := s.schema.CreateRuntimeTasks(ctx, cmd)
	if err != nil {
		return CreateTasksResult{}, err
	}
	out := CreateTasksResult{Tasks: make([]CreatedTask, len(rows))}
	for i, row := range rows {
		detail, err := runtimeTaskCommandResult(row, nil)
		if err != nil {
			return CreateTasksResult{}, err
		}
		out.Tasks[i] = CreatedTask{Ref: in.Tasks[i].Ref, Task: detail.Task}
	}
	return out, nil
}
