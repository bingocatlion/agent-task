// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestBoundedNativeAdmissionAndTaskRecovery(t *testing.T) {
	run, dispatch := projectAutoProposal("bounded-script", 8, false)
	var err error
	run.ID, err = RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	run.Status = "running"
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	input, err := encodeTaskInput(task)
	if err != nil {
		t.Fatal(err)
	}
	command := runCommand{state: commandActive, run: run,
		fixedAdmission: &fixedRunAdmissionEvidence{RunnerID: coordinatorRunner},
		nativeScript:   &fixedNativeScriptEvidence{TaskID: task.ID, RunnerID: task.RunnerID, NodeID: task.NodeID, Input: input}}
	row := scyllaTaskRow{id: task.ID, run: run.ID, runner: task.RunnerID, node: task.NodeID, provider: task.Provider,
		maxAttempts: task.MaxAttempts, input: input}
	if !boundedNativeTaskMatches(command, row) {
		t.Fatal("native task lost bounded recovery")
	}
	for _, change := range []func(*runCommand){
		func(c *runCommand) { c.run.Repository.RepositoryID = "legacy-repository" },
		func(c *runCommand) { c.run.Repositories = []domain.RepositoryContext{{RepositoryID: "repository"}} },
		func(c *runCommand) { c.run.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto },
		func(c *runCommand) {
			c.fixedAdmission = &fixedRunAdmissionEvidence{RunnerID: coordinatorRunner, Auto: &projectAutoPlacement{}}
		},
		func(c *runCommand) { c.run.WorkflowSnapshot.Nodes = nil },
		func(c *runCommand) { c.state = commandDeleted },
	} {
		changed := command
		change(&changed)
		if !errors.Is(validateBoundedAdmission(changed, coordinatorRunner), ErrFixedNativeScriptUnsupported) ||
			boundedNativeTaskMatches(changed, row) {
			t.Fatal("bounded Worker admitted unsupported work")
		}
	}
	for _, change := range []func(*scyllaTaskRow){
		func(r *scyllaTaskRow) { r.id += "-other" }, func(r *scyllaTaskRow) { r.node += "-other" },
		func(r *scyllaTaskRow) { r.run += "-other" }, func(r *scyllaTaskRow) { r.runner += "-other" },
		func(r *scyllaTaskRow) { r.input = []byte("other") }, func(r *scyllaTaskRow) { r.maxAttempts++ },
	} {
		changed := row
		change(&changed)
		if boundedNativeTaskMatches(command, changed) {
			t.Fatal("bounded reaper accepted a different task")
		}
	}
	command.run.Status = "succeeded"
	held := FixedAdmissionTicket{RunnerID: coordinatorRunner, RunID: run.ID}
	command.workspaceCleanup = &fixedNativeCleanupEvidence{Held: held, WorkspaceIdentity: strings.Repeat("a", 64),
		TaskID: nativeCleanupTaskID(held, task.ID), RecoveryGeneration: 1}
	cleanup := command.workspaceCleanup.runnerTask()
	row.id, row.node, row.maxAttempts = cleanup.ID, cleanup.NodeID, cleanup.MaxAttempts
	row.input, err = encodeTaskInput(cleanup)
	if err != nil || !boundedNativeTaskMatches(command, row) {
		t.Fatalf("native cleanup lost bounded recovery: %v", err)
	}
	command.workspaceCleanup.RecoveryGeneration++
	if boundedNativeTaskMatches(command, row) {
		t.Fatal("bounded reaper accepted an earlier cleanup generation")
	}
}
