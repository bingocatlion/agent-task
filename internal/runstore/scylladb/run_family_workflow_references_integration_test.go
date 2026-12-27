// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"
)

func TestScyllaExecutionRunFamilyLookupAndWorkflowDeletion(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Minute)
	defer stop()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	refCatalog := installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	if _, err := applyCatalog(ctx, session, keyspace, false, runFamilyChildrenSuffix); err == nil {
		t.Fatal("child lookup installed without its run family catalog")
	}
	familyCatalog, err := applyCatalog(ctx, session, keyspace, false, runFamilyCatalogSuffix)
	assertScyllaCatalogInstalled(t, familyCatalog, refCatalog.Version+1, err)
	installed, err := applyCatalog(ctx, session, keyspace, false, runFamilyChildrenSuffix)
	assertScyllaCatalogInstalled(t, installed, familyCatalog.Version+1, err)
	readback, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !slices.Equal(readback.History, installed.History) ||
		!slices.Equal(installed.History[:familyCatalog.Version], familyCatalog.History) {
		t.Fatalf("the child lookup altered or lost the audited predecessors: %v", err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	first := openScyllaRunFamilyFixture(t, ctx, session, keyspace)
	other, err := OpenRunsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	second := other.families
	workflows, err := OpenWorkflowsRepo(ctx, peer, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := OpenIssuesRepo(ctx, peer, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	for _, published := range []bool{true, false} {
		name := "unpublished"
		if published {
			name = "published"
		}
		t.Run(name, func(t *testing.T) {
			root := scyllaFamilyRootFixture(t)
			rootID, err := RunIDForDispatch(root.ExecutionContext.ProjectID, "family-"+name)
			if err != nil {
				t.Fatal(err)
			}
			root.ID, root.ExecutionContext.RunID, root.ExecutionContext.TraceID = rootID, rootID, rootID
			root.WorkflowSnapshot.Nodes[0].SOPWorkflowID = "family-child-" + name
			if err := first.initialize(ctx, root); err != nil {
				t.Fatal(err)
			}
			attempt := runFamilyAttempt{Parent: root.ID, Node: root.WorkflowSnapshot.Nodes[0].ID, Number: 1}
			draft := scyllaFamilyChildFixture(root, attempt.Node, root.WorkflowSnapshot.Nodes[0].SOPWorkflowID, "work", "")
			definition := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{ID: draft.WorkflowID, Name: draft.WorkflowID,
				ProjectID: draft.ExecutionContext.ProjectID, AutoSelectSandbox: true,
				Nodes: []domain.WorkflowNode{{ID: "work", Type: "script", ScriptLanguage: "shell", Script: "printf fixture"}}})
			definition, err = workflows.PublishWorkflow(definition.ID)
			if err != nil {
				t.Fatal(err)
			}
			draft.WorkflowSnapshot = definition
			draft.WorkflowSnapshot.AutoSelectSandbox = false
			draft.WorkflowSnapshot.SandboxProfileID = root.WorkflowSnapshot.SandboxProfileID
			draft.WorkflowSnapshot.SandboxSnapshot = root.WorkflowSnapshot.SandboxSnapshot
			locator := familyChildLocator{Root: root.ID, Project: root.ExecutionContext.ProjectID, Attempt: attempt}
			id := attempt.childID()

			var child domain.Run
			var pending *familyChildReference
			if published {
				var created bool
				child, created, err = first.attach(ctx, root.ID, draft, "worker-a", 1, 1)
				if err != nil || !created || child.ID != id {
					t.Fatalf("publish original child: %q, %t, %v", child.ID, created, err)
				}
				visible, err := second.readChild(ctx, id, locator.Project)
				if err != nil || visible.ID != id || visible.ExecutionContext.ParentRunID != root.ID || visible.WorkflowID != definition.ID {
					t.Fatalf("lookup did not prove the scoped published child: %q, %v", visible.ID, err)
				}
				if visible, err := second.readChild(ctx, id, "other"); visible.ID != "" || !errors.Is(err, runstore.ErrRunDispatchNotFound) {
					t.Fatalf("lookup exposed a child to a different project: %q, %v", visible.ID, err)
				}
			} else {
				pending, err = first.reserveChildReference(ctx, locator, draft.WorkflowSnapshot)
				if err != nil || pending == nil {
					t.Fatalf("stage the original reference before the family write: %v", err)
				}
				if visible, err := second.readChild(ctx, id, locator.Project); visible.ID != "" || !errors.Is(err, runstore.ErrRunDispatchNotFound) {
					t.Fatalf("an index candidate alone became visible: %q, %v", visible.ID, err)
				}
			}

			ticket, err := workflows.beginWorkflowDeletion(ctx, definition)
			if err != nil {
				t.Fatal(err)
			}
			finished, err := workflows.resumeWorkflowDeletion(ctx, ticket.workflowDeletionTicket, other, issues)
			if err != nil {
				t.Fatal(err)
			}
			if published {
				if finished.phase != workflowDeleteAborted {
					t.Fatalf("an attached child did not stop deletion: %q", finished.phase)
				}
				child.Status = "succeeded"
				if err := first.writeGraph(ctx, root.ID, child, "worker-a", 1); err != nil {
					t.Fatal(err)
				}
				next, err := workflows.beginWorkflowDeletion(ctx, definition)
				if err != nil {
					t.Fatal(err)
				}
				finished, err = workflows.resumeWorkflowDeletion(ctx, next.workflowDeletionTicket, other, issues)
				if err != nil || finished.phase != workflowDeleteCommitted {
					t.Fatalf("a terminal child kept blocking a later deletion: %q, %v", finished.phase, err)
				}
				historical, err := second.readChild(ctx, id, locator.Project)
				if err != nil || historical.ID != id || historical.Status != "succeeded" {
					t.Fatalf("workflow deletion lost published child history: %q, %v", historical.ID, err)
				}
				return
			}
			if finished.phase != workflowDeleteCommitted {
				t.Fatalf("the unpublished child blocked deletion: %q", finished.phase)
			}
			sealed, err := second.readReceipt(ctx, root.ID, id)
			if err != nil || !sealed.Sealed || sealed.Reference == nil || *sealed.Reference != *pending {
				t.Fatalf("the original attempt lacked its durable seal: %+v, %v", sealed, err)
			}
			head, err := first.readHead(ctx, root.ID)
			if err != nil {
				t.Fatal(err)
			}
			parent, err := first.readGraph(ctx, head, root.ID)
			if err != nil {
				t.Fatal(err)
			}
			child, err = prepareRunFamilyChild(head, []domain.Run{parent}, attempt, draft)
			if err != nil {
				t.Fatal(err)
			}
			parent.Nodes[attempt.Node].ChildRunID = id
			if _, applied, err := first.publish(ctx, head, parent, child, attempt, pending); err != nil || applied {
				t.Fatalf("a late writer bypassed the same-partition seal: %t, %v", applied, err)
			}
			if _, err := second.readChild(ctx, id, locator.Project); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("the sealed child became visible: %v", err)
			}
		})
	}
}
