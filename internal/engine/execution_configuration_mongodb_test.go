// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"encoding/base64"
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoExecutionConfigurationRuntimeCredentialAndRepository(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	vault, err := executionmongo.OpenProjectCredentialsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	repositories, err := executionmongo.OpenRepositoriesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "mongo-runtime-vault-owner"})
	if err != nil {
		t.Fatal(err)
	}
	member, err := accounts.RefreshIdentity(domain.User{LoginName: "mongo-runtime-vault-member"})
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: "mongo-runtime-vault-project", Name: "Project", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: member.ID, Role: domain.ProjectRoleMember}}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	repository := domain.Repository{ID: "runtime-default", Name: "Mongo default repository", ProjectID: project.ID,
		CloneURL: "https://git.example.invalid/runtime.git"}
	if _, err := repositories.SaveRepository(ctx, repository, domain.Repository{}, repositorystore.Actor{UserID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	project, _ = projects.Project(project.ID)
	project.DefaultRepositoryID = repository.ID
	if err := projects.PutProjectForRepositoryActor(project, repositorystore.Actor{UserID: owner.ID}); err != nil {
		t.Fatal(err)
	}

	secret := "fixture-runtime-secret"
	id := "runtime-secret-id"
	input := domain.ProjectCredentialInput{Name: "Fixture", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "PROJECT_RUNTIME_TOKEN", Value: &secret}}}
	if _, err := vault.SaveProjectCredential(ctx, project.ID, id, true, input); err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{
		CredentialBindings: vault.ValidateWorkflowCredentialBindings,
	})
	if err != nil {
		t.Fatal(err)
	}
	draft := domain.WorkflowDefinition{ID: "native-credential-workflow", Name: "Runtime credential workflow",
		ProjectID: project.ID, AutoSelectSandbox: true, ProjectCredentialIDs: []string{id},
		Nodes: []domain.WorkflowNode{{ID: "review", Name: "Review", Type: "approval"}}}
	stored, err := workflows.SaveWorkflow(draft)
	if err != nil {
		t.Fatal(err)
	}
	invalid := draft
	invalid.ID, invalid.ProjectCredentialIDs = "invalid-credential-workflow", []string{"missing-project-credential"}
	if _, err := workflows.SaveWorkflow(invalid); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("workflow accepted unavailable project credential: %v", err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	e := NewWithExecutionConfiguration(sql, nil, workflows, nil, ExecutionConfiguration{
		Repositories: repositories, ProjectCredentials: vault, Projects: projects, Accounts: accounts,
	})
	run := domain.Run{WorkflowSnapshot: stored,
		ExecutionContext: domain.TelemetryContext{ProjectID: project.ID, ResponsibleUserID: member.ID}}
	env, err := e.ResolveRunProjectCredentialEnv(ctx, run)
	if err != nil || env[input.Fields[0].Name] != secret {
		t.Fatalf("resolve scoped Mongo runtime credentials: %v", err)
	}
	names, err := e.runProjectCredentialNames(ctx, run)
	if err != nil || len(names) != 1 || names[0] != input.Fields[0].Name {
		t.Fatalf("runtime credential metadata: %v", err)
	}
	selection := e.sopSandboxSelection(run.WorkflowSnapshot, run.ExecutionContext, nil, "fixture",
		[]domain.SandboxProfile{{ID: "native", Driver: domain.SandboxDriverNative}}, "")
	if len(selection.Repositories) != 1 || selection.Repositories[0] != repository.Name {
		t.Fatal("engine repository selection did not read Mongo project defaults")
	}
	current, _ := projects.Project(project.ID)
	current.Members[0].Role = domain.ProjectRoleViewer
	if err := projects.PutProject(current); err != nil {
		t.Fatal(err)
	}
	env, err = e.ResolveRunProjectCredentialEnv(ctx, run)
	if env != nil || !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("demoted actor recovered a runtime secret: %v", err)
	}
}
