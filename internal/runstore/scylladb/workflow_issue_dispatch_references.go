// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"

	"github.com/gocql/gocql"
)

const workflowIssueDispatchReferenceKind = "issue-dispatch"

type issueDispatchWorkflowFence struct {
	Generation int64      `json:"generation"`
	Operation  gocql.UUID `json:"operation"`
}

func (f issueDispatchWorkflowFence) valid() bool {
	return f.Generation > 0 && f.Operation != (gocql.UUID{})
}

type workflowIssueDispatchLocator struct {
	Issue     workflowIssueLocator `json:"issue"`
	Key       string               `json:"key"`
	ProjectID string               `json:"project"`
}

func issueDispatchWorkflowMutation(receipt scyllaIssueDispatchReceipt) (issueWorkflowMutation, error) {
	fence := receipt.WorkflowFence
	if fence == nil || !fence.valid() {
		return issueWorkflowMutation{}, errWorkflowReferenceInvalid
	}
	locator := workflowIssueDispatchLocator{
		Issue: workflowIssueLocator{ID: receipt.Intent.IssueID, Revision: receipt.HeadRevision, Operation: fence.Operation.String()},
		Key:   receipt.Intent.Key, ProjectID: receipt.Intent.ProjectID,
	}
	key, err := json.Marshal(locator)
	if err != nil {
		return issueWorkflowMutation{}, err
	}
	// The original intent, task identity, and source digest survive dispatch
	// transitions. The draft is intentionally discarded at the terminal write.
	proof, err := json.Marshal(struct {
		Link   issueExecutionLink
		Source string
	}{receipt.link(), receipt.SourceDigest})
	if err != nil {
		return issueWorkflowMutation{}, err
	}
	command := workflowReferenceCommand{
		kind: workflowIssueDispatchReferenceKind, key: string(key), fingerprint: issueDispatchDigest(proof), op: fence.Operation,
	}
	if !command.valid() {
		return issueWorkflowMutation{}, errWorkflowReferenceInvalid
	}
	_, shard := command.address()
	part := workflowReferencePartition{workflow: receipt.Task.WorkflowID, generation: fence.Generation, shard: shard}
	if !part.valid() {
		return issueWorkflowMutation{}, errWorkflowReferenceInvalid
	}
	return issueWorkflowMutation{locator: locator.Issue, operation: command.op, fingerprint: command.fingerprint,
		references: []issueWorkflowReference{{partition: part, command: command}}}, nil
}

func (r *IssuesRepo) reserveIssueDispatchWorkflow(ctx context.Context, receipt *scyllaIssueDispatchReceipt,
	op gocql.UUID,
) (*issueWorkflowMutation, error) {
	if r.workflowReferences == nil {
		return nil, nil
	}
	draft, err := receipt.draftRun()
	if err != nil {
		return nil, err
	}
	part, epoch, err := r.workflowReferences.workflowReferenceTarget(ctx, draft.WorkflowID, receipt.Intent.ProjectID, &draft.WorkflowSnapshot)
	if err != nil {
		return nil, err
	}
	if part.generation == 0 {
		return nil, errWorkflowReferenceInvalid
	}
	receipt.WorkflowFence = &issueDispatchWorkflowFence{Generation: part.generation, Operation: op}
	mutation, err := issueDispatchWorkflowMutation(*receipt)
	if err != nil {
		return nil, err
	}
	ref := mutation.references[0]
	reserved, err := r.workflowReferences.references.reserveOpenWorkflowReference(ctx, ref.partition, epoch, ref.command)
	if err != nil {
		return nil, err
	}
	if reserved.settled {
		return nil, errWorkflowReferenceStale
	}
	return &mutation, nil
}

func (r *IssuesRepo) settleIssueDispatchWorkflow(ctx context.Context, receipt scyllaIssueDispatchReceipt) error {
	if receipt.WorkflowFence == nil {
		return nil
	}
	if r.workflowReferences == nil || receipt.State != issueDispatchDenied && receipt.State != issueDispatchPublished {
		return errWorkflowReferenceInvalid
	}
	mutation, err := issueDispatchWorkflowMutation(receipt)
	if err != nil {
		return err
	}
	return r.settleIssueWorkflowMutation(ctx, &mutation)
}

func (r *IssuesRepo) deniedIssueDispatch(ctx context.Context, receipt scyllaIssueDispatchReceipt) error {
	if err := r.settleIssueDispatchWorkflow(ctx, receipt); err != nil {
		return err
	}
	return issueDispatchDenial(receipt.Denial)
}

func (r *IssuesRepo) confirmIssueDispatchWorkflowPublication(ctx context.Context, receipt scyllaIssueDispatchReceipt,
	canonical runCommand,
) error {
	link := receipt.link()
	if receipt.State != issueDispatchPublished || canonical.fixedAdmission == nil ||
		issueExecutionLinkFor(canonical) != link || !receipt.matchesRun(canonical.run) ||
		(canonical.state != commandActive && canonical.state != commandDeleted) {
		return errWorkflowReferenceInvalid
	}
	proof, found, err := r.readIssueExecutionLink(ctx, link.IssueID, issueDispatchPublicationKind, link.RunID)
	if err != nil {
		return err
	}
	if !found || proof != link {
		return errWorkflowReferenceInvalid
	}
	return nil
}

func (r *IssuesRepo) recoverWorkflowIssueDispatchReference(ctx context.Context, part workflowReferencePartition,
	command workflowReferenceCommand, runs *RunsRepo,
) error {
	var locator workflowIssueDispatchLocator
	if err := json.Unmarshal([]byte(command.key), &locator); err != nil || command.kind != workflowIssueDispatchReferenceKind ||
		!validProjectID(locator.Issue.ID) || !validProjectID(locator.ProjectID) || !validIssueReservationKey(locator.Key) ||
		locator.Issue.Revision < 1 || locator.Issue.Operation != command.op.String() {
		return errWorkflowReferenceInvalid
	}
	ref := issueWorkflowReference{partition: part, command: command}
	mutation := issueWorkflowMutation{locator: locator.Issue, operation: command.op, fingerprint: command.fingerprint,
		references: []issueWorkflowReference{ref}}
	outcome, err := r.sealIssueWorkflowMutation(ctx, &mutation)
	if err != nil {
		return err
	}
	if outcome == issueWorkflowSealed {
		return r.settleIssueWorkflowMutation(ctx, &mutation)
	}

	dispatches := IssueDispatches{issues: r}
	for range issueMutationAttempts {
		receipt, found, err := r.readIssueDispatch(ctx, locator.Issue.ID, locator.Key)
		if err != nil {
			return err
		}
		if !found {
			return errWorkflowReferenceInvalid
		}
		stored, err := issueDispatchWorkflowMutation(receipt)
		if err != nil || stored.references[0] != ref {
			return errWorkflowReferenceInvalid
		}
		switch receipt.State {
		case issueDispatchDenied:
			return r.settleIssueWorkflowMutation(ctx, &mutation)
		case issueDispatchPublished:
			if err := runs.requireIssueCalendarAuthorization(ctx, receipt); err != nil {
				return err
			}
			link := receipt.link()
			canonical, err := runs.readDispatchCommand(ctx, link.ProjectID, link.DispatchKey)
			if err != nil {
				return err
			}
			if err := r.confirmIssueDispatchWorkflowPublication(ctx, receipt, canonical); err != nil {
				return err
			}
			return r.settleIssueWorkflowMutation(ctx, &mutation)
		}
		row, issue, err := dispatches.dispatchIssue(ctx, receipt.Intent)
		if err != nil {
			return err
		}
		if row.dispatchKey != receipt.Intent.Key {
			continue
		}
		switch receipt.State {
		case issueDispatchReserved:
			// The same Issue CAS orders this denial against a concurrent arm.
			// Calendar authorization alone cannot create a Run.
			if _, err := r.decideIssueDispatch(ctx, row, receipt, "workflow"); err != nil {
				return err
			}
		case issueDispatchArmed:
			// An armed receipt can already have a Run. Recover that exact
			// publication, including its frozen calendar authorization.
			run, err := runs.allocateIssueDispatch(ctx, r, receipt)
			if err != nil {
				return err
			}
			if _, err := r.publishIssueDispatch(ctx, row, issue, receipt, run); err != nil {
				return err
			}
		}
	}
	return errWorkflowDeletePending
}
