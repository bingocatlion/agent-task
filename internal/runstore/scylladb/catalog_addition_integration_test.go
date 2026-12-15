// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionCatalogResumesV5AfterPartialColumnAddition(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != 4 || len(before.Attempts) != 0 {
		t.Fatalf("catalog v4: version=%d err=%v", before.Version, err)
	}
	prior := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable), candidates: qualifiedTable(keyspace, projectCandidateTable)}
	const id = "pre-v5-project"
	if err := prior.PutProject(domain.Project{ID: id, Name: "Pre-existing project", OwnerID: 17,
		Members: []domain.ProjectMember{{UserID: 18, Role: domain.ProjectRoleMaintainer}},
	}); err != nil {
		t.Fatal(err)
	}
	readPrior := func() ([]byte, []byte, int64, int64) {
		t.Helper()
		var settings, members []byte
		var settingsTime, membersTime int64
		query := "SELECT settings, members, writetime(settings), writetime(members) FROM " + prior.projects + " WHERE project_id=?"
		if err := session.QueryWithContext(ctx, query, id).Consistency(gocql.LocalSerial).
			Scan(&settings, &members, &settingsTime, &membersTime); err != nil || settingsTime <= 0 || membersTime <= 0 {
			t.Fatalf("read original project bytes: %v", err)
		}
		return settings, members, settingsTime, membersTime
	}
	settings, roster, settingsTime, rosterTime := readPrior()
	step := plan[4]
	prepared, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.executeSchema(ctx, step.statements[0]); err != nil {
		t.Fatal(err)
	}
	if err := db.executeSchema(ctx, step.additions[0].statement()); err != nil {
		t.Fatal(err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	interrupted, err := AuditCatalog(ctx, second, keyspace)
	if err != nil || interrupted.Version != 4 || len(interrupted.Attempts) != 1 || interrupted.Attempts[0].BatchID != prepared.batch {
		t.Fatalf("partial v5 audit did not preserve the prepared receipt: %+v, %v", interrupted, err)
	}
	if _, err := OpenProjectsRepo(ctx, second, keyspace); err == nil {
		t.Fatal("project authority attached before v5 was fully applied")
	}
	upgraded := runConcurrentScyllaCatalog(t, ctx, keyspace, []*gocql.Session{session, second}, false)
	if !slices.Equal(upgraded.History[:4], before.History) || upgraded.History[4].BatchID != prepared.batch {
		t.Fatal("v5 resumption changed a prior migration or replaced the prepared batch")
	}
	afterSettings, afterRoster, afterSettingsTime, afterRosterTime := readPrior()
	if !bytes.Equal(settings, afterSettings) || !bytes.Equal(roster, afterRoster) || settingsTime != afterSettingsTime || rosterTime != afterRosterTime {
		t.Fatal("adding v5 columns rewrote historical project authority")
	}
	projects, err := OpenProjectsRepo(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := projects.readRecordWith(ctx, id, projectJoinRequestsColumn|projectCredentialMetadataColumn|projectCredentialValuesColumn)
	if err != nil || !found || row.ownerID != 17 || len(row.joinRequests) != 0 || len(row.credentialMetadata) != 0 || len(row.credentialValues) != 0 {
		t.Fatalf("pre-v5 project does not have empty nullable extension fields: found=%t, err=%v", found, err)
	}
}

func TestScyllaExecutionCatalogRejectsUnauditedOrOutOfOrderProjectColumns(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prepared bool
		column   int
	}{
		{name: "no prepared receipt"},
		{name: "out of order", prepared: true, column: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, session, keyspace := testScyllaCatalog(t)
			db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
			step := plan[4]
			if tc.prepared {
				if _, err := db.prepare(ctx, step); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.executeSchema(ctx, step.additions[tc.column].statement()); err != nil {
				t.Fatal(err)
			}
			audit, err := ApplyCatalog(ctx, session, keyspace, false)
			if err == nil || !strings.Contains(err.Error(), "unexpected columns") || audit.Version != 4 {
				t.Fatalf("unknown physical shape was accepted or applied: version=%d err=%v", audit.Version, err)
			}
		})
	}
}

func TestScyllaExecutionCatalogResumesV6PreservingV5ProjectExtensions(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	if len(plan) < 6 {
		t.Fatal("execution catalog v6 is missing")
	}
	priorStep := plan[4]
	priorReceipt, err := db.prepare(ctx, priorStep)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(ctx, plan[:5], priorStep); err != nil {
		t.Fatal(err)
	}
	if err := db.seal(ctx, priorReceipt); err != nil {
		t.Fatal(err)
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != 5 || len(before.Attempts) != 0 {
		t.Fatalf("catalog v5: version=%d err=%v", before.Version, err)
	}
	prior := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable),
		candidates: qualifiedTable(keyspace, projectCandidateTable), resourceIDs: qualifiedTable(keyspace, projectResourceIDsTable)}
	const id = "pre-v6-project"
	if err := prior.PutProject(domain.Project{ID: id, Name: "Pre-existing project", OwnerID: 17}); err != nil {
		t.Fatal(err)
	}
	join, err := prior.CreateProjectJoinRequest(id, 18, domain.ProjectRoleMember, "Existing pending request")
	if err != nil {
		t.Fatal(err)
	}
	readPrior := func() ([]byte, int64) {
		t.Helper()
		var requests []byte
		var written int64
		query := "SELECT join_requests, writetime(join_requests) FROM " + prior.projects + " WHERE project_id=?"
		if err := session.QueryWithContext(ctx, query, id).Consistency(gocql.LocalSerial).Scan(&requests, &written); err != nil || written <= 0 {
			t.Fatalf("read prior join journal: %v", err)
		}
		return requests, written
	}
	requests, written := readPrior()
	step := plan[5]
	prepared, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.executeSchema(ctx, step.statements[0]); err != nil {
		t.Fatal(err)
	}
	if err := db.executeSchema(ctx, step.additions[0].statement()); err != nil {
		t.Fatal(err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	partial, err := AuditCatalog(ctx, second, keyspace)
	if err != nil || partial.Version != 5 || len(partial.Attempts) != 1 || partial.Attempts[0].BatchID != prepared.batch {
		t.Fatalf("partial v6 was not reconciled with v5 columns: %+v, %v", partial, err)
	}
	if _, err := OpenProjectsRepo(ctx, second, keyspace); err == nil {
		t.Fatal("partially migrated project authority accepted a connection")
	}
	upgraded := runConcurrentScyllaCatalog(t, ctx, keyspace, []*gocql.Session{session, second}, false)
	if !slices.Equal(upgraded.History[:5], before.History) || upgraded.History[5].BatchID != prepared.batch {
		t.Fatal("v6 resumption changed prior ledger history or replaced the prepared receipt")
	}
	after, afterWritten := readPrior()
	if !bytes.Equal(requests, after) || written != afterWritten {
		t.Fatal("v6 rewrote the pre-existing v5 join journal")
	}
	projects, err := OpenProjectsRepo(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := projects.readRecordWith(ctx, id, projectRepositoriesColumn|projectRepositoryTransferColumn)
	if err != nil || !found || len(row.repositories) != 0 || row.repositoryTransfer != "" {
		t.Fatalf("v5 project did not retain empty v6 extension fields: found=%t err=%v", found, err)
	}
	if request, found := projects.ProjectJoinRequest(join.ID); !found || request.Status != domain.JoinRequestPending || request.UserID != 18 {
		t.Fatal("v5 join locator no longer retrieves the original request")
	}
}

func installScyllaCatalogBeforeProjectExtensions(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) (catalogDB, []catalogMigration) {
	t.Helper()
	plan, err := readCatalogPlan()
	if err != nil || len(plan) < 5 {
		t.Fatalf("v5 migration unavailable: %v", err)
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
		t.Fatal(err)
	}
	for _, step := range plan[:4] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range step.statements {
			if err := db.executeSchema(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	return db, plan
}
