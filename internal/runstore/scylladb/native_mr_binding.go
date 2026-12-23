// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitwork"

	"github.com/gocql/gocql"
)

// NativeMRRun identifies the exact original Issue dispatch, independent of
// current Issue links or a more recent attempt.
type NativeMRRun struct {
	ProjectID, IssueID, RunID, DispatchKey string
}

type nativeMROrigin struct {
	Run                  NativeMRRun
	Repository, Task     string
	ProviderProject, URL string
	Remote, Target, Work string
	IID                  int
	RepositoryScope      gocql.UUID
}

type nativeMRBinding struct {
	Origin                            nativeMROrigin
	IssueRevision, RunVersion         int64
	RepositoryVersion, ProjectVersion int64
	ActorVersion, RunCreatedNS        int64
	IssueOperation, RunOperation      gocql.UUID
	DispatchOperation, Approval       gocql.UUID
	RepositoryOperation               gocql.UUID
	ProjectOperation, ActorOperation  gocql.UUID
	ArtifactID, ArtifactDigest        string
	RegisteredBy                      int64
}

type nativeMRRead struct {
	binding nativeMRBinding
	attempt businessNativeAttemptRead
}

const nativeMRArtifactLimit = 8192

// The stage is a fixed, non-sensitive label. Keep the underlying error
// available to errors.Is without exposing row or transport contents in logs.
type nativeMRProofError struct {
	stage string
	cause error
}

func (e nativeMRProofError) Error() string { return "native MR proof unavailable at " + e.stage }
func (e nativeMRProofError) Unwrap() error { return e.cause }

func nativeMRProofFailure(stage string, cause error) error {
	return nativeMRProofError{stage: stage, cause: errors.Join(errNativeMRUnavailable, cause)}
}

func (r *NativeMRObservationsRepo) readBinding(ctx context.Context, input NativeMRRun, polling bool) (nativeMRRead, error) {
	var zero nativeMRRead
	if !validProjectID(input.ProjectID) || !validProjectID(input.IssueID) || !validProjectID(input.DispatchKey) {
		return zero, nativeMRProofFailure("coordinates", nil)
	}
	issue, found, err := r.native.issues.issueRecord(ctx, input.IssueID, businessNativeIssueWitnessFields|issuePayload)
	if err != nil || !found || issue.project != input.ProjectID || issue.deletionState != "" || issue.executionPending != 0 || issue.dispatchKey != "" {
		return zero, nativeMRProofFailure("issue_head", err)
	}
	receipt, found, err := r.native.issues.readIssueDispatch(ctx, input.IssueID, input.DispatchKey)
	if err != nil || !found || receipt.State != issueDispatchPublished || receipt.Intent.ProjectID != input.ProjectID || receipt.Calendar != nil ||
		receipt.ImportedGeneration != nil || receipt.Task.TriggerOrigin != "manual" || receipt.Task.RunID != input.RunID || receipt.Intent.ActorID <= 0 {
		return zero, nativeMRProofFailure("dispatch_receipt", err)
	}
	attempt, err := r.native.readBusinessNativeAttempt(ctx, receipt.link())
	if err != nil || attempt.attempt.Run.Status != "succeeded" {
		return zero, nativeMRProofFailure("settled_attempt", err)
	}
	command, err := r.native.runs.readCommand(ctx, attempt.address)
	if err != nil || command.version != attempt.attempt.RunVersion || command.operation != attempt.operation ||
		!receipt.matchesRun(command.run) {
		return zero, nativeMRProofFailure("run_command", err)
	}
	if !verifiedNativeMRCheckout(command.run, command.nativeScript) {
		return zero, nativeMRProofFailure("verified_checkout", nil)
	}
	repository, ok := directNativeMRCheckout(command.run)
	if !ok {
		return zero, nativeMRProofFailure("direct_target", nil)
	}
	project, found, err := r.repositories.readRepositoryProject(ctx, input.ProjectID)
	if err != nil || !found || !project.archived.IsZero() || project.repositoryTransfer != "" {
		return zero, nativeMRProofFailure("project_authority", err)
	}
	actor, err := r.native.issues.accounts.readAccount(ctx, receipt.Intent.ActorID, false)
	if err != nil || actor.version <= 0 {
		return zero, nativeMRProofFailure("account_authority", err)
	}
	if polling {
		value, issueErr := issue.issue()
		if issueErr != nil || actor.state != accountActive || !project.membership().HasWritableMember(receipt.Intent.ActorID) ||
			value.LatestTaskID != receipt.Task.ID {
			return zero, nativeMRProofFailure("poll_grant", issueErr)
		}
	}
	head, found, err := r.repositories.currentRepositoryDirectory(ctx, repository.RepositoryID)
	if err != nil || !found || head.projectID != input.ProjectID {
		return zero, nativeMRProofFailure("repository_head", err)
	}
	catalog, err := readRepositoryCatalog(project)
	if err != nil {
		return zero, nativeMRProofFailure("repository_catalog", err)
	}
	current, found := repositoryEntry(catalog, head)
	remote := canonicalNativeMRRemote(repository.CloneURL)
	if !found || remote == "" || canonicalNativeMRRemote(current.CloneURL) != remote ||
		current.Provider != repository.Provider || current.GongfengProjectID != repository.GongfengProjectID ||
		domain.NormalizeBranchName(current.DefaultBranch) != repository.DefaultBranch {
		return zero, nativeMRProofFailure("repository_identity", nil)
	}
	approval, artifact, ok := nativeMRRunProof(command)
	if !ok {
		return zero, nativeMRProofFailure("approved_mr_output", nil)
	}
	if err := r.verifyNativeMRArtifactTask(ctx, attempt, artifact); err != nil {
		return zero, nativeMRProofFailure("runner_artifact_receipt", err)
	}
	resolved, body, err := r.artifacts.OpenArtifactContent(ctx, input.RunID, artifact.ID)
	if err != nil {
		return zero, nativeMRProofFailure("artifact_open", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(body, nativeMRArtifactLimit+1))
	if err := errors.Join(readErr, body.Close()); err != nil || resolved != artifact ||
		int64(len(raw)) != artifact.Size || artifactDigest(raw) != artifact.SHA256 {
		return zero, nativeMRProofFailure("artifact_digest", err)
	}
	rawURL := strings.TrimSpace(string(raw))
	provider, iid, canonical, ok := domain.ParseDeliveryMRURL(rawURL)
	if !ok || rawURL != canonical || nativeMRProviderRemote(provider) != remote {
		return zero, nativeMRProofFailure("provider_identity", nil)
	}
	binding := nativeMRBinding{Origin: nativeMROrigin{Run: input, Repository: repository.RepositoryID, Task: receipt.Task.ID,
		ProviderProject: provider, IID: iid, URL: canonical, Remote: remote, Target: repository.BaseBranch, Work: repository.WorkBranch,
		RepositoryScope: head.scope},
		IssueRevision: issue.revision, RunVersion: command.version, RepositoryVersion: head.version, ProjectVersion: project.version,
		ActorVersion: actor.version, RunCreatedNS: command.run.CreatedAt.UnixNano(), IssueOperation: issue.operation, RunOperation: command.operation,
		DispatchOperation: receipt.operation, Approval: approval, RepositoryOperation: head.op, ProjectOperation: project.operation,
		ActorOperation: actor.operation, ArtifactID: artifact.ID, ArtifactDigest: artifact.SHA256, RegisteredBy: receipt.Intent.ActorID}
	if !binding.valid() {
		return zero, nativeMRProofFailure("binding", nil)
	}
	return nativeMRRead{binding: binding, attempt: attempt}, nil
}

// Published Issue receipts release their draft. The settled command's first
// Runner invocation retains the authorized checkout that was actually used.
func verifiedNativeMRCheckout(run domain.Run, script *fixedNativeScriptEvidence) bool {
	if script == nil {
		return false
	}
	first := script
	if len(first.Prior) > 0 {
		first = &first.Prior[0]
	}
	task, err := first.task(run.ID)
	frozen, shapeErr := fixedNativeGitRepositories(run)
	if err != nil || shapeErr != nil || task.Invocation == nil || !task.Invocation.VerifiedGitHTTPS {
		return false
	}
	return task.Invocation.GitHTTPUserID == run.ExecutionContext.ResponsibleUserID &&
		slices.Equal(task.Invocation.Repositories, frozen)
}

// A fixed native output carries no checkout directory. Bind only a run with
// one writable checkout and its frozen direct-mainline target.
func directNativeMRCheckout(run domain.Run) (domain.RepositoryContext, bool) {
	var out domain.RepositoryContext
	for _, current := range run.RepositoryContexts() {
		if current.AlignOnly || current.ReadOnly {
			continue
		}
		if out.RepositoryID != "" || !validProjectID(current.RepositoryID) {
			return domain.RepositoryContext{}, false
		}
		out = current
	}
	return out, out.RepositoryID != "" && domain.ValidGitBranchName(out.BaseBranch) && out.BaseBranch == out.DefaultBranch &&
		domain.ValidGitBranchName(out.WorkBranch) && out.WorkBranch != out.BaseBranch
}

func nativeMRRunProof(command runCommand) (gocql.UUID, domain.Artifact, bool) {
	var zero gocql.UUID
	run := command.run
	node := run.Nodes["mr"]
	script := command.nativeScript
	if node == nil || node.Status != "succeeded" || node.Attempt < 1 || script == nil {
		return zero, domain.Artifact{}, false
	}
	artifact := domain.Artifact{}
	for i := len(run.Artifacts) - 1; i >= 0; i-- {
		current := run.Artifacts[i]
		if current.NodeID == "mr" && current.Name == "mr-body" {
			artifact = current
			break
		}
	}
	if artifact.RunID != run.ID || artifact.Attempt != node.Attempt || artifact.Size < 1 || artifact.Size > nativeMRArtifactLimit ||
		artifact.BlobID == "" || artifact.RepositoryDir != "" || canonicalSHA256(artifact.SHA256) != artifact.SHA256 || artifact.SHA256 == "" {
		return zero, domain.Artifact{}, false
	}
	// A validated settled command can have a terminal approval or a
	// persisted intermediate gate. Require an approval from this graph.
	approval := command.nativeApproval
	if approval == nil {
		approval = script.lastPassedChainGate()
	}
	if approval == nil || approval.Decision == nil || approval.Decision.Rejected || !approval.validDecision() {
		return zero, domain.Artifact{}, false
	}
	return approval.Decision.Operation, artifact, true
}

func (r *NativeMRObservationsRepo) verifyNativeMRArtifactTask(ctx context.Context, attempt businessNativeAttemptRead, artifact domain.Artifact) error {
	for _, proof := range attempt.proofs {
		if proof.node != "mr" || proof.script == nil || domain.RunnerOutputBlobID(proof.id, artifact.Path, proof.script.RunnerAttempt) != artifact.BlobID {
			continue
		}
		row, err := r.native.tasks.readTask(ctx, proof.id, true)
		if err != nil || !proof.matches(artifact.RunID, row) || row.status != domain.RunnerTaskSuccess {
			return errors.Join(errNativeMRUnavailable, err)
		}
		task, err := row.task()
		if err != nil || task.Outputs == nil {
			return errors.Join(errNativeMRUnavailable, err)
		}
		blob := task.Outputs.FileBlobs[artifact.Path]
		if blob.ID == artifact.BlobID && blob.SHA256 == artifact.SHA256 && blob.Size == artifact.Size {
			return nil
		}
	}
	return errNativeMRUnavailable
}

func canonicalNativeMRRemote(clone string) string {
	remote, _, err := gitwork.GitHTTPRepositoryURL(clone)
	if err != nil || !strings.HasPrefix(remote, "https://") {
		return ""
	}
	return strings.TrimSuffix(remote, ".git")
}

func nativeMRProviderRemote(project string) string {
	if strings.HasPrefix(project, "github:") {
		return "https://github.com/" + strings.TrimPrefix(project, "github:")
	}
	if _, host, path, ok := domain.ExternalMRProject(project); ok {
		return "https://" + host + "/" + path
	}
	if repo, ok := domain.ParseGongfengRepoURL(project); ok && repo.Project == project {
		return repo.WebURL
	}
	return ""
}
