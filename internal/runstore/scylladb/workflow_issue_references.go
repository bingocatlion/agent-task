// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const (
	workflowIssueReferenceKind = "issue-binding"
	issueWorkflowMarkerKind    = 9
	issueWorkflowApplied       = "applied"
	issueWorkflowSealed        = "sealed"
)

type workflowIssueLocator struct {
	ID        string `json:"issue"`
	Revision  int64  `json:"revision"`
	Operation string `json:"operation"`
}

type issueWorkflowReference struct {
	partition workflowReferencePartition
	command   workflowReferenceCommand
}

type issueWorkflowMutation struct {
	locator     workflowIssueLocator
	operation   gocql.UUID
	fingerprint string
	references  []issueWorkflowReference
}

type issueWorkflowOutcome struct {
	Revision    int64  `json:"revision"`
	Fingerprint string `json:"fingerprint"`
	State       string `json:"state"`
}

func (r *IssuesRepo) reserveIssueWorkflowChanges(ctx context.Context, previous scyllaIssueRecord, proposed domain.Issue,
	payload []byte, operation gocql.UUID,
) (*issueWorkflowMutation, error) {
	if r.workflowReferences == nil {
		return nil, nil
	}
	workflows := issuestore.OpenWorkflowIDs(proposed)
	if len(workflows) == 0 {
		return nil, nil
	}
	if previous.revision > 0 && previous.project == proposed.ProjectID {
		old, err := previous.issue()
		if err != nil {
			return nil, err
		}
		before := issuestore.OpenWorkflowIDs(old)
		workflows = slices.DeleteFunc(workflows, func(id string) bool { return slices.Contains(before, id) })
	}
	if len(workflows) == 0 {
		return nil, nil
	}
	mutation := &issueWorkflowMutation{locator: workflowIssueLocator{ID: proposed.ID, Revision: previous.revision + 1, Operation: operation.String()},
		operation: operation, fingerprint: fmt.Sprintf("%x", sha256.Sum256(payload))}
	key, err := json.Marshal(mutation.locator)
	if err != nil {
		return nil, err
	}
	command := workflowReferenceCommand{kind: workflowIssueReferenceKind, key: string(key), fingerprint: mutation.fingerprint, op: operation}
	for _, workflowID := range workflows {
		part, epoch, err := r.workflowReferences.workflowReferenceTarget(ctx, workflowID, proposed.ProjectID, nil)
		if err != nil {
			if len(mutation.references) == 0 {
				return nil, err
			}
			return nil, errors.Join(err, r.rejectIssueWorkflowMutation(ctx, mutation))
		}
		if part.generation == 0 {
			continue
		}
		_, part.shard = command.address()
		receipt, err := r.workflowReferences.references.reserveOpenWorkflowReference(ctx, part, epoch, command)
		if err != nil || receipt.settled {
			if err == nil {
				err = errWorkflowReferenceStale
			}
			return nil, errors.Join(err, r.rejectIssueWorkflowMutation(ctx, mutation))
		}
		mutation.references = append(mutation.references, issueWorkflowReference{partition: part, command: command})
	}
	if len(mutation.references) == 0 {
		return nil, nil
	}
	return mutation, nil
}

func (r *IssuesRepo) insertIssueWorkflowOutcome(batch *gocql.Batch, mutation *issueWorkflowMutation, state string) error {
	payload, err := json.Marshal(issueWorkflowOutcome{Revision: mutation.locator.Revision, Fingerprint: mutation.fingerprint, State: state})
	if err != nil {
		return err
	}
	batch.Query("INSERT INTO "+r.authority+" (issue_id,kind,entry_id,operation_id,payload) VALUES (?,?,?,?,?) IF NOT EXISTS",
		mutation.locator.ID, issueWorkflowMarkerKind, mutation.locator.Operation, mutation.operation, payload)
	return nil
}

func (r *IssuesRepo) readIssueWorkflowOutcome(ctx context.Context, mutation *issueWorkflowMutation) (string, error) {
	var payload []byte
	var operation gocql.UUID
	err := r.query(ctx, "SELECT operation_id,payload FROM "+r.authority+" WHERE issue_id=? AND kind=? AND entry_id=?",
		mutation.locator.ID, issueWorkflowMarkerKind, mutation.locator.Operation).Consistency(gocql.LocalSerial).Scan(&operation, &payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var outcome issueWorkflowOutcome
	if operation != mutation.operation || json.Unmarshal(payload, &outcome) != nil || outcome.Revision != mutation.locator.Revision ||
		outcome.Fingerprint != mutation.fingerprint || outcome.State != issueWorkflowApplied && outcome.State != issueWorkflowSealed {
		return "", errWorkflowReferenceInvalid
	}
	return outcome.State, nil
}

// sealIssueWorkflowMutation fences the original operation only. Unlike a
// write to the Issue head, it cannot close the requirement or deny a new edit.
func (r *IssuesRepo) sealIssueWorkflowMutation(ctx context.Context, mutation *issueWorkflowMutation) (string, error) {
	batch := r.issueExecutionBatch(ctx)
	if err := r.insertIssueWorkflowOutcome(batch, mutation, issueWorkflowSealed); err != nil {
		return "", err
	}
	applied, err := r.applyIssueDispatchBatch(batch)
	if applied && err == nil {
		return issueWorkflowSealed, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	state, readErr := r.readIssueWorkflowOutcome(proof, mutation)
	if readErr == nil && state != "" {
		return state, nil
	}
	return "", errors.Join(ErrIssueContentCommitUnknown, err, readErr)
}

func (r *IssuesRepo) rejectIssueWorkflowMutation(ctx context.Context, mutation *issueWorkflowMutation) error {
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	state, err := r.sealIssueWorkflowMutation(proof, mutation)
	if err != nil || state != issueWorkflowSealed {
		return errors.Join(ErrIssueContentCommitUnknown, err)
	}
	return r.settleIssueWorkflowMutation(proof, mutation)
}

func (r *IssuesRepo) settleIssueWorkflowMutation(ctx context.Context, mutation *issueWorkflowMutation) error {
	for _, reference := range mutation.references {
		if err := r.workflowReferences.references.settleConfirmed(ctx, reference.partition, reference.command); err != nil {
			return err
		}
	}
	return nil
}

func (r *IssuesRepo) applyIssueWorkflowMutation(ctx context.Context, batch *gocql.Batch, mutation *issueWorkflowMutation) (bool, error) {
	if err := r.insertIssueWorkflowOutcome(batch, mutation, issueWorkflowApplied); err != nil {
		return false, err
	}
	applied, err := r.applyIssueDispatchBatch(batch)
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if !applied || err != nil {
		var state string
		var readErr error
		if err != nil {
			state, readErr = r.readIssueWorkflowOutcome(proof, mutation)
		} else {
			state, readErr = r.sealIssueWorkflowMutation(proof, mutation)
		}
		if state == "" || readErr != nil {
			return false, errors.Join(ErrIssueContentCommitUnknown, err, readErr)
		}
		applied = state == issueWorkflowApplied
	}
	return applied, r.settleIssueWorkflowMutation(proof, mutation)
}

func (r *IssuesRepo) recoverWorkflowIssueReference(ctx context.Context, part workflowReferencePartition, command workflowReferenceCommand) error {
	mutation := issueWorkflowMutation{operation: command.op, fingerprint: command.fingerprint,
		references: []issueWorkflowReference{{partition: part, command: command}}}
	if err := json.Unmarshal([]byte(command.key), &mutation.locator); err != nil || command.kind != workflowIssueReferenceKind ||
		!validProjectID(mutation.locator.ID) || mutation.locator.Revision < 1 || mutation.locator.Operation != command.op.String() {
		return errWorkflowReferenceInvalid
	}
	if _, err := r.sealIssueWorkflowMutation(ctx, &mutation); err != nil {
		return err
	}
	return r.settleIssueWorkflowMutation(ctx, &mutation)
}
