// SPDX-License-Identifier: GPL-3.0-only
package runnertaskstore

import (
	"slices"
	"time"

	"agentflow/internal/domain"
)

const LeaseExpiredFailure = "lease expired"

// Finish clears the lease and removes secrets before a terminal task is
// persisted. The caller supplies the terminal status and result first.
func Finish(task *domain.RunnerTask, now time.Time) {
	scrubCredentials(task)
	task.CompletedAt = &now
	task.LeaseOwner = ""
	task.LeaseUntil = nil
	task.UpdatedAt = now
}

// Expire handles a task whose lease has expired. Requeued tasks keep their
// attempt history and invocation; the next claim advances the fencing attempt.
func Expire(task *domain.RunnerTask, now time.Time) {
	task.DesiredState = ""
	if task.Attempt >= task.MaxAttempts {
		task.Status = domain.RunnerTaskFailed
		task.Error = LeaseExpiredFailure
		Finish(task, now)
		return
	}
	task.Status = domain.RunnerTaskQueued
	task.LeaseOwner = ""
	task.LeaseUntil = nil
	task.UpdatedAt = now
}

// TaskForPersistence removes credentials attached only after a runner
// authenticates and claims the task. Task-scoped provider and repository
// credentials still needed by an eligible runner remain in the queue.
func TaskForPersistence(task domain.RunnerTask) domain.RunnerTask {
	task.GitSSHKnownHosts = nil
	task.ProjectCredentialEnv = nil
	if task.Invocation != nil && (task.Invocation.VerifiedGitHTTPS || task.Invocation.GitSSHKeys != nil || task.Invocation.GitHTTPCredentials != nil || task.Invocation.GitHTTPSOrigins != nil) {
		invocation := *task.Invocation
		invocation.GitSSHKeys = nil
		invocation.GitHTTPCredentials = nil
		invocation.GitHTTPSOrigins = nil
		if invocation.VerifiedGitHTTPS {
			scrubInvocationRepositories(&invocation)
		}
		task.Invocation = &invocation
	}
	return task
}

func scrubCredentials(task *domain.RunnerTask) {
	*task = TaskForPersistence(*task)
	if task.PreviewArchive != nil {
		preview := *task.PreviewArchive
		preview.UploadToken = ""
		task.PreviewArchive = &preview
	}
	if task.Invocation == nil {
		return
	}
	invocation := *task.Invocation
	invocation.CodeBuddyAPIKey = ""
	invocation.CodeBuddyBaseURL = ""
	invocation.CodeBuddyInternetEnvironment = ""
	invocation.CodexAPIKey = ""
	invocation.CodexBaseURL = ""
	invocation.ClaudeCodeAPIKey = ""
	invocation.ClaudeCodeBaseURL = ""
	invocation.AgentCLIAPIKey = ""
	invocation.AgentCLIBaseURL = ""
	invocation.GitSSHUserID = 0
	invocation.GitHTTPUserID = 0
	scrubInvocationRepositories(&invocation)
	task.Invocation = &invocation
}

func scrubInvocationRepositories(invocation *domain.RunnerInvocation) {
	if invocation.Repository != nil {
		repository := *invocation.Repository
		scrubRepository(&repository)
		invocation.Repository = &repository
	}
	// Each checkout can have its own credentials.
	invocation.Repositories = slices.Clone(invocation.Repositories)
	for i := range invocation.Repositories {
		scrubRepository(&invocation.Repositories[i])
	}
}

func scrubRepository(repository *domain.RunnerRepository) {
	repository.GitToken = ""
	repository.CloneURL = domain.StripURLCredentials(repository.CloneURL)
}
