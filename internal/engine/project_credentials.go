package engine

import (
	"context"
	"fmt"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
)

func (e *Engine) ResolveRunProjectCredentialEnv(ctx context.Context, run domain.Run) (map[string]string, error) {
	if len(run.WorkflowSnapshot.ProjectCredentialIDs) == 0 {
		return nil, nil
	}
	projectID, actor, err := e.runCredentialScope(run)
	if err != nil {
		return nil, err
	}
	credentials := e.executionCredentialStore()
	if scoped, ok := credentials.(projectcredentialstore.ActorStore); ok {
		return scoped.ResolveProjectCredentialEnvForActor(ctx, projectID, run.WorkflowSnapshot.ProjectCredentialIDs, actor, true)
	}
	return credentials.ResolveProjectCredentialEnv(ctx, projectID, run.WorkflowSnapshot.ProjectCredentialIDs)
}

func (e *Engine) runProjectCredentialNames(ctx context.Context, run domain.Run) ([]string, error) {
	projectID, actor, err := e.runCredentialScope(run)
	if err != nil {
		return nil, err
	}
	credentials := e.executionCredentialStore()
	if scoped, ok := credentials.(projectcredentialstore.ActorStore); ok {
		return scoped.ProjectCredentialVariableNamesForActor(ctx, projectID, run.WorkflowSnapshot.ProjectCredentialIDs, actor)
	}
	return credentials.ProjectCredentialVariableNames(ctx, projectID, run.WorkflowSnapshot.ProjectCredentialIDs)
}

func (e *Engine) runCredentialScope(run domain.Run) (string, projectcredentialstore.Actor, error) {
	wf := run.WorkflowSnapshot
	projectID := run.ExecutionContext.ProjectID
	if wf.Generic || projectID == "" || projectID != wf.ProjectID {
		return "", projectcredentialstore.Actor{}, fmt.Errorf("请将 LOOP 复制到当前项目后重新绑定凭据")
	}
	actor, err := e.executionCredentialActor(run.ExecutionContext.ResponsibleUserID)
	if err != nil {
		return "", actor, fmt.Errorf("运行责任人无权使用项目凭据")
	}
	if _, scoped := e.executionCredentialStore().(projectcredentialstore.ActorStore); !scoped {
		project, found := e.executionProject(projectID)
		use, _ := domain.ProjectCredentialAccess(project, actor.UserID, actor.PlatformAdmin)
		if !found || project.ID != projectID || !use {
			return "", actor, fmt.Errorf("运行责任人无权使用项目凭据")
		}
	}
	return projectID, actor, nil
}

func (e *Engine) requireProjectCredentialRunner(workflow domain.WorkflowDefinition, runnerID string) error {
	if len(workflow.ProjectCredentialIDs) == 0 || runnerID == "" {
		return nil
	}
	runner, ok := e.executionRunnerDirectory().Runner(runnerID)
	if !ok || !runner.SupportsProjectCredentials() {
		return fmt.Errorf("执行机器需升级至 %s 才能使用项目凭据", domain.RunnerVersionProjectCredentials)
	}
	return nil
}
