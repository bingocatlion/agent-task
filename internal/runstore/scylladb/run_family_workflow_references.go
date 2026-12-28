// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const workflowChildReferenceKind = "child-attachment"

var errWorkflowChildInUse = errors.New("an attached child Run still references this ScyllaDB workflow generation")

type familyChildReference struct {
	Generation  int64  `json:"generation"`
	Fingerprint string `json:"fingerprint"`
}

func (r familyChildReference) valid() bool {
	return r.Generation > 0 && validIssueDispatchDigest(r.Fingerprint)
}

type workflowChildTarget struct {
	Root  string `json:"root"`
	Child string `json:"child"`
}

func childReferenceCommand(part workflowReferencePartition, target workflowChildTarget, fingerprint string) (workflowReferenceCommand, error) {
	key, err := json.Marshal(target)
	if err != nil {
		return workflowReferenceCommand{}, err
	}
	cmd := workflowReferenceCommand{kind: workflowChildReferenceKind, key: string(key), fingerprint: fingerprint}
	cmd.op = admissionOperation(part.workflow, part.generation, cmd.kind+"\x00"+cmd.key+"\x00"+cmd.fingerprint)
	if !cmd.valid() {
		return workflowReferenceCommand{}, errWorkflowReferenceInvalid
	}
	return cmd, nil
}

func familyWorkflowReferenceFingerprint(workflow domain.WorkflowDefinition) string {
	return issueDispatchDigest(fmt.Appendf(nil, "%q/%d/%d", workflow.ID, workflow.Revision, workflow.Version))
}

func (s runFamilyAuthority) reserveChildReference(ctx context.Context, locator familyChildLocator,
	workflow domain.WorkflowDefinition,
) (*familyChildReference, error) {
	if s.children == "" {
		return nil, nil
	}
	if s.workflows == nil {
		return nil, errWorkflowReferenceInvalid
	}
	if err := s.stageChildLocator(ctx, locator); err != nil {
		return nil, err
	}
	part, epoch, err := s.workflows.workflowReferenceTarget(ctx, workflow.ID, locator.Project, &workflow)
	if err != nil || part.generation == 0 {
		return nil, err
	}
	fingerprint := familyWorkflowReferenceFingerprint(workflow)
	target := workflowChildTarget{Root: locator.Root, Child: locator.Attempt.childID()}
	cmd, err := childReferenceCommand(part, target, fingerprint)
	if err != nil {
		return nil, err
	}
	_, part.shard = cmd.address()
	receipt, err := s.workflows.references.reserveOpenWorkflowReference(ctx, part, epoch, cmd)
	if err != nil {
		return nil, err
	}
	if receipt.settled {
		return nil, errWorkflowReferenceStale
	}
	return &familyChildReference{Generation: part.generation, Fingerprint: fingerprint}, nil
}

func (s runFamilyAuthority) recoverChildReference(ctx context.Context, part workflowReferencePartition,
	receipt workflowReferenceReceipt,
) error {
	cmd := receipt.command
	var target workflowChildTarget
	if cmd.kind != workflowChildReferenceKind || json.Unmarshal([]byte(cmd.key), &target) != nil {
		return errWorkflowReferenceInvalid
	}
	expected, err := childReferenceCommand(part, target, cmd.fingerprint)
	if err != nil || expected != cmd {
		return errWorkflowReferenceInvalid
	}
	locator, err := s.readChildLocator(ctx, target.Child)
	if err != nil {
		return err
	}
	if locator.Root != target.Root {
		return errWorkflowReferenceInvalid
	}
	head, err := s.readHead(ctx, locator.Root)
	if err != nil || head.project != locator.Project {
		return errors.Join(errWorkflowReferenceInvalid, err)
	}
	reference := familyChildReference{Generation: part.generation, Fingerprint: cmd.fingerprint}
	record, err := s.readReceipt(ctx, locator.Root, target.Child)
	if errors.Is(err, gocql.ErrNotFound) {
		record, err = s.sealChildAttempt(ctx, locator, runFamilyReceipt{
			Attempt: locator.Attempt, Workflow: part.workflow, Operation: cmd.op, Reference: &reference, Sealed: true,
		})
	}
	if err != nil {
		return err
	}
	if record.Attempt != locator.Attempt || record.Workflow != part.workflow || record.Reference == nil || *record.Reference != reference {
		return errWorkflowReferenceInvalid
	}
	if !record.Sealed {
		active, err := s.activeChildReference(ctx, locator, record)
		if err != nil {
			return err
		}
		if active {
			return errWorkflowChildInUse
		}
	}
	return s.workflows.references.settleConfirmed(ctx, part, cmd)
}

// The publication and the seal compete for the exact same receipt slot in the
// root partition. No read timeout or absent lookup alone can deny a later write.
func (s runFamilyAuthority) sealChildAttempt(ctx context.Context, locator familyChildLocator, denial runFamilyReceipt) (runFamilyReceipt, error) {
	body, err := json.Marshal(denial)
	if err != nil {
		return runFamilyReceipt{}, err
	}
	child := locator.Attempt.childID()
	batch := s.batch(ctx)
	s.insertPayload(batch, locator.Root, runFamilyReceiptKind, child, body)
	applied, err := s.apply(batch)
	if applied && err == nil {
		return denial, nil
	}
	record, readErr := s.readReceipt(ctx, locator.Root, child)
	if readErr != nil {
		return runFamilyReceipt{}, errors.Join(ErrRunCommitUnknown, err, readErr)
	}
	return record, nil
}

func (s runFamilyAuthority) activeChildReference(ctx context.Context, locator familyChildLocator, receipt runFamilyReceipt) (bool, error) {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, locator.Root)
		if err != nil {
			return false, err
		}
		active, err := s.readActiveChildLineage(ctx, head, receipt)
		if err != nil {
			return false, err
		}
		again, err := s.readHead(ctx, head.root)
		if err != nil {
			return false, err
		}
		if again.version == head.version {
			return active, nil
		}
	}
	return false, errWorkflowDeletePending
}

func (s runFamilyAuthority) readActiveChildLineage(ctx context.Context, head runFamilyHead, receipt runFamilyReceipt) (bool, error) {
	for range runstore.NativeRunnerChildMaxLineage {
		if receipt.Sealed {
			return false, errWorkflowReferenceInvalid
		}
		id := receipt.Attempt.childID()
		parent, err := s.readGraph(ctx, head, receipt.Attempt.Parent)
		if err != nil {
			return false, err
		}
		child, err := s.readFamilyChild(ctx, head, parent, receipt.Attempt, id, receipt.Workflow)
		if err != nil {
			return false, err
		}
		node := parent.Nodes[receipt.Attempt.Node]
		if node == nil || node.NodeID != receipt.Attempt.Node {
			return false, errWorkflowReferenceInvalid
		}
		if domain.TerminalRunStatus(child.Status) || domain.TerminalRunStatus(parent.Status) ||
			node.Attempt != receipt.Attempt.Number || node.ChildRunID == "" {
			return false, nil
		}
		if node.ChildRunID != id {
			return false, errWorkflowReferenceInvalid
		}
		if parent.ID == head.root {
			if !validFamilyRoot(parent) {
				return false, errWorkflowReferenceInvalid
			}
			return true, nil
		}
		receipt, err = s.readReceipt(ctx, head.root, parent.ID)
		if err != nil {
			return false, err
		}
	}
	return false, errWorkflowReferenceInvalid
}
