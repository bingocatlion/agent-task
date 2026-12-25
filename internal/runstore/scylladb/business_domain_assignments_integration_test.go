// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessDomainAssignmentUpgradeResumesBothLineages(t *testing.T) {
	for _, lineage := range []struct {
		name  string
		issue bool
	}{{"ordinary", false}, {"issue-import", true}} {
		t.Run(lineage.name, func(t *testing.T) {
			ctx, session, keyspace := testScyllaCatalog(t)
			base, err := ApplyCatalog(ctx, session, keyspace, true)
			assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion-1, err)
			if lineage.issue {
				base, err = ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion, err)
			}
			if _, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace); err == nil {
				t.Fatal("assignment upgrade bypassed the directory predecessor")
			}
			directory, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, directory, base.Version+1, err)
			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendBusinessDomainAssignmentCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureTable(ctx, step.tables[0], step.statements[0]); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace); err == nil {
				t.Fatal("repository opened on prepared but incomplete tables")
			}
			installed, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, directory.Version+1, err)
			if !slices.Equal(installed.History[:directory.Version], directory.History) ||
				installed.History[directory.Version].BatchID != prepared.batch || hasMySQLIssueDispatchCatalog(installed) != lineage.issue {
				t.Fatal("assignment upgrade changed the previous release ledger")
			}
			if _, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScyllaExecutionBusinessDomainAssignmentsFenceDisableAndOwnerTransfer(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion-1, err)
	directory, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, directory, base.Version+1, err)
	installed, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, directory.Version+1, err)
	store, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: "assignment", OwnerID: 9}); err != nil {
		t.Fatal(err)
	}
	if err := store.domains.PutBusinessDomain(domain.BusinessDomain{ID: "example", Name: "Example", Active: true}, nil); err != nil {
		t.Fatal(err)
	}
	stale := BusinessDomainAssignmentRequest{ProjectID: "assignment", TargetID: "example", ActorID: 9, OwnerOnly: true,
		OperationID: "ba510000-0000-4000-8000-000000000001"}
	stageBusinessDomainTestAssignment(t, ctx, store, stale)
	if err := store.domains.reserveAssignment(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if err := store.domains.reserveAssignment(ctx, stale); err != nil {
		t.Fatalf("the same reservation was not replayable: %v", err)
	}
	value, err := store.domains.BusinessDomain(stale.TargetID)
	if err != nil {
		t.Fatal(err)
	}
	value.Active = false
	if err := store.domains.PutBusinessDomain(value, &value.UpdatedAt); !errors.Is(err, errBusinessDomainChanged) {
		t.Fatalf("disable raced past the held target reservation: %v", err)
	}
	transferred, ok := projects.Project(stale.ProjectID)
	if !ok {
		t.Fatal("project missing")
	}
	transferred.OwnerID = 10
	if err := projects.PutProject(transferred); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetProjectBusinessDomain(ctx, stale); !errors.Is(err, errProjectAssignmentConflict) {
		t.Fatalf("revoked owner reservation could reach the project: %v", err)
	}
	if err := store.domains.PutBusinessDomain(value, &value.UpdatedAt); err != nil {
		t.Fatalf("terminal abort did not release the target: %v", err)
	}
	if err := store.domains.reserveAssignment(ctx, stale); !errors.Is(err, errBusinessDomainReservation) {
		t.Fatalf("a delayed reserve recreated an aborted target claim: %v", err)
	}
	if history, err := store.ProjectBusinessDomainHistory(ctx, stale.ProjectID); err != nil || len(history) != 0 {
		t.Fatalf("revoked reservation wrote an audit event: %v %v", history, err)
	}
	value, err = store.domains.BusinessDomain(stale.TargetID)
	if err != nil {
		t.Fatal(err)
	}
	value.Active = true
	if err := store.domains.PutBusinessDomain(value, &value.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	current := stale
	current.OperationID, current.ActorID = "ba510000-0000-4000-8000-000000000002", 10
	stageBusinessDomainTestAssignment(t, ctx, store, current)
	row, err := store.readProject(ctx, current.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.advanceAssignment(ctx, row); err != nil {
		t.Fatal(err)
	}
	// Simulate the API exiting after the authoritative project CAS but before
	// archival. The pending committed event must be readable exactly once.
	history, err := projects.ProjectBusinessDomainHistory(current.ProjectID)
	if err != nil || len(history) != 1 || history[0].ToDomainID != current.TargetID || history[0].ActorID != current.ActorID {
		t.Fatalf("pending committed audit is missing: %+v %v", history, err)
	}
	if err := projects.SetProjectBusinessDomain(current.ProjectID, current.ExpectedID, current.TargetID, current.ActorID, current.Reason, current.OwnerOnly); err != nil {
		t.Fatalf("project API replay did not finalize the original assignment: %v", err)
	}
	event, err := store.SetProjectBusinessDomain(ctx, current)
	if err != nil || event.ID != history[0].ID {
		t.Fatalf("idempotent recovery changed the event: %+v %v", event, err)
	}
	reassigned, ok := projects.Project(current.ProjectID)
	if !ok || reassigned.BusinessDomainID != current.TargetID {
		t.Fatalf("project did not publish its authoritative assignment: %+v", reassigned)
	}
	var candidate string
	if err := session.QueryWithContext(ctx, "SELECT project_id FROM "+store.candidates+" WHERE domain_id=? AND project_id=?",
		current.TargetID, current.ProjectID).Consistency(gocql.LocalQuorum).Scan(&candidate); err != nil || candidate != current.ProjectID {
		t.Fatalf("assignment published without its target lookup candidate: %q %v", candidate, err)
	}
	reassigned.BusinessDomainID = ""
	if err := projects.PutProject(reassigned); err == nil {
		t.Fatal("ordinary settings could replace the authoritative assignment")
	}
	detach := BusinessDomainAssignmentRequest{ProjectID: current.ProjectID, ExpectedID: current.TargetID, ActorID: 20,
		OperationID: "ba510000-0000-4000-8000-000000000003"}
	stageBusinessDomainTestAssignment(t, ctx, store, detach)
	if err := projects.SetProjectBusinessDomain(detach.ProjectID, detach.ExpectedID, detach.TargetID, detach.ActorID, detach.Reason, detach.OwnerOnly); err != nil {
		t.Fatalf("project API did not resume the reserved assignment: %v", err)
	}
	if replay, err := store.SetProjectBusinessDomain(ctx, detach); err != nil || replay.ToDomainID != "" {
		t.Fatalf("project API replaced the reserved operation instead of resuming it: %+v %v", replay, err)
	}
	if err := projects.SetProjectBusinessDomain(detach.ProjectID, "", "", detach.ActorID, "", false); err != nil {
		t.Fatalf("an unchanged assignment became a new project operation: %v", err)
	}
	if replay, err := store.SetProjectBusinessDomain(ctx, current); err != nil || replay.ID != event.ID {
		t.Fatalf("a completed assignment could not be replayed after a later move: %+v %v", replay, err)
	}
	if history, err := store.ProjectBusinessDomainHistory(ctx, current.ProjectID); err != nil || len(history) != 2 || history[1].ID != event.ID {
		t.Fatalf("audit did not retain two ordered unique assignments: %+v %v", history, err)
	}
	abandoned := current
	abandoned.OperationID = "ba510000-0000-4000-8000-000000000004"
	stageBusinessDomainTestAssignment(t, ctx, store, abandoned)
	if err := store.RecoverProjectBusinessDomain(ctx, abandoned.ProjectID, abandoned.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := store.domains.reserveAssignment(ctx, abandoned); !errors.Is(err, errBusinessDomainReservation) {
		t.Fatalf("a delayed first reserve was able to outlive recovery: %v", err)
	}
}

func stageBusinessDomainTestAssignment(t *testing.T, ctx context.Context, store *BusinessDomainAssignmentsRepo, request BusinessDomainAssignmentRequest) {
	t.Helper()
	row, err := store.readProject(ctx, request.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := store.writeAssignmentCommand(ctx, request.ProjectID, row, businessDomainCommand{Phase: assignmentReserved, Request: request}); err != nil || !applied {
		t.Fatalf("could not prepare assignment: %t %v", applied, err)
	}
}
