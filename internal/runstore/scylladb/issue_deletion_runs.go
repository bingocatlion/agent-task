// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (r *issueExecutionDeletion) verifyIssueDeletionRun(ctx context.Context, link issueExecutionLink) (runCommand, error) {
	address, err := commandAddress(link.RunID)
	if err != nil {
		return runCommand{}, issuestore.ErrIssueDeletionUnverified
	}
	command, err := r.admission.runs.readCommand(ctx, address)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return runCommand{}, issuestore.ErrIssueDeletionUnverified
	}
	if err != nil {
		return runCommand{}, err
	}
	run := command.run
	if command.state != commandActive && command.state != commandDeleted || issueExecutionLinkFor(command) != link ||
		run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" || run.ExecutionContext.ParentNodeID != "" || run.ExecutionContext.WorkspaceRunID != "" {
		return runCommand{}, issuestore.ErrIssueDeletionUnverified
	}
	if !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() || run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() ||
		command.nativeCheckpoint != nil && command.nativeCheckpoint.activeAt(command.serverNow) {
		return runCommand{}, issuestore.ErrIssueBusy
	}
	admission := command.fixedAdmission
	started := fixedRunEverStarted(run) || command.nativeScript != nil
	if admission == nil {
		if started || run.AdmissionState != "" && run.AdmissionState != "unstarted" || command.workspaceCleanup != nil {
			return runCommand{}, issuestore.ErrIssueDeletionUnverified
		}
	} else {
		if admission.Settled == nil {
			return runCommand{}, issuestore.ErrIssueBusy
		}
		ticket, found, err := r.admission.queue.ReadTicket(ctx, admission.RunnerID, run.ID)
		if err != nil {
			return runCommand{}, err
		}
		if !found || ticket != *admission.Settled {
			return runCommand{}, issuestore.ErrIssueDeletionUnverified
		}
		if started {
			if err := r.verifyIssueDeletionCleanup(ctx, command, ticket); err != nil {
				return runCommand{}, err
			}
		}
	}
	settled, err := issueRunSettled(ctx, r.closure.tasks, command)
	if err != nil {
		return runCommand{}, err
	}
	if !settled {
		return runCommand{}, issuestore.ErrIssueBusy
	}
	return command, nil
}

func (r *issueExecutionDeletion) verifyIssueDeletionCleanup(ctx context.Context, command runCommand, ticket FixedAdmissionTicket) error {
	cleanup := command.workspaceCleanup
	if cleanup == nil || !cleanup.authorizesReleased(ticket) || command.run.WorkspaceCleanedAt.IsZero() ||
		command.run.WorkspaceCleanedAt.UnixMilli() != cleanup.Receipt.CompletedMS {
		return issuestore.ErrIssueDeletionUnverified
	}
	receipt, err := r.closure.tasks.nativeWorkspaceCleanupReceipt(ctx, *cleanup)
	if err != nil || receipt != *cleanup.Receipt {
		return errors.Join(issuestore.ErrIssueDeletionUnverified, err)
	}
	return nil
}

func (r *RunsRepo) tombstoneIssueRun(ctx context.Context, deletion issueDeletionCommand, run runCommand) (bool, error) {
	if !r.issueDeletionEnabled || deletion.State != issueDeletionApplying || run.version == math.MaxInt64 ||
		run.projectID != deletion.ProjectID || run.run.ExecutionContext.IssueID != deletion.IssueID {
		return false, issuestore.ErrIssueDeletionUnverified
	}
	issues := IssuesRepo{session: r.session, authority: issueAuthorityForCommands(r.table), deletionEnabled: true}
	head, found, err := issues.issueRecord(ctx, deletion.IssueID, issueExecution|issueDispatch)
	if err != nil || !found {
		return false, errors.Join(issuestore.ErrIssueDeletionUnverified, err)
	}
	current, err := issues.readIssueDeletion(ctx, head)
	if err != nil {
		return false, err
	}
	if current.ID != deletion.ID {
		return false, issuestore.ErrIssueDeletionUnverified
	}
	if current.State != issueDeletionApplying || current.After != deletion.After || current.Count != deletion.Count {
		return false, nil
	}
	link, found, err := issues.nextIssueDeletionLink(ctx, head, current.After)
	if err != nil || !found || issueExecutionLinkFor(run) != link {
		return false, errors.Join(issuestore.ErrIssueDeletionUnverified, err)
	}
	op := admissionOperation(run.run.ID, 0, "issue-delete/"+deletion.ID.String())
	if run.state == commandDeleted {
		if run.issueDeletionID == (gocql.UUID{}) || run.issueDeletionID == deletion.ID && run.operation == op {
			return true, nil
		}
		return false, issuestore.ErrIssueDeletionConflict
	}
	query := "UPDATE " + r.table + " SET command_state=?,command_version=?,operation_id=?,issue_deletion_id=?" +
		" WHERE command_id=? IF command_version=? AND command_state=?"
	applied, err := r.cas(ctx, query, commandDeleted, run.version+1, op, deletion.ID, run.address, run.version, commandActive)
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	stored, readErr := r.readCommand(proof, run.address)
	if readErr == nil && stored.state == commandDeleted && stored.issueDeletionID == deletion.ID && stored.operation == op &&
		stored.version == run.version+1 && issueExecutionLinkFor(stored) == link {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err, readErr)
}
