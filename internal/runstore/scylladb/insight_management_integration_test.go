// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionInsightManagementFencesAuthorityAndRecovers(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	for _, lineage := range []struct {
		name    string
		version int
		imports bool
	}{{"ordinary", 34, false}, {"issue-import", 35, true}} {
		t.Run(lineage.name, func(t *testing.T) {
			_, session, keyspace := testScyllaCatalogWithReplication(t, replication)
			ctx, stop := context.WithTimeout(t.Context(), 120*time.Second)
			defer stop()
			base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, lineage.imports)
			for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
				ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog, ApplyInsightSourcesCatalog,
				ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
			} {
				next, err := apply(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, next, base.Version+1, err)
				base = next
			}
			old := openInsightWriteFixture(t, ctx, session, keyspace)
			if manager, intake, err := OpenInsightHTTPStorage(ctx, session, keyspace, old.sources.projects, old.sources.accounts); err != nil || manager != nil || intake != nil {
				t.Fatalf("predecessor unexpectedly opened Insight HTTP: %v", err)
			}
			if _, err := OpenInsightManagementRepo(ctx, session, keyspace, old.sources); !errors.Is(err, errInsightManagementUnavailable) {
				t.Fatalf("old release exposed guarded source management: %v", err)
			}
			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendInsightManagementCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureColumnAddition(ctx, plan, step.Version, step.additions[0]); err != nil {
				t.Fatal(err)
			}
			installed, err := ApplyInsightManagementCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, lineage.version, err)
			if !slices.Equal(installed.History[:base.Version], base.History) || installed.History[base.Version].BatchID != prepared.batch {
				t.Fatal("management migration rewrote its predecessor or lost its prepared receipt")
			}
			replay, err := ApplyInsightProjectHistoryCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, replay, installed.Version, err)

			peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			writer := openInsightWriteFixture(t, ctx, session, keyspace)
			other := openInsightWriteFixture(t, ctx, peer, keyspace)
			if _, _, err := OpenInsightHTTPStorage(ctx, session, keyspace, old.sources.projects, old.sources.accounts); !errors.Is(err, errInsightSourceUnavailable) {
				t.Fatalf("new audited release silently accepted stale authority adapters: %v", err)
			}
			if sources, intake, err := OpenInsightHTTPStorage(ctx, session, keyspace, writer.sources.projects, writer.sources.accounts); err != nil || sources == nil || intake == nil {
				t.Fatalf("new audited release did not open both live Insight capabilities: %v", err)
			}
			manager, err := OpenInsightManagementRepo(ctx, session, keyspace, writer.sources)
			if err != nil {
				t.Fatal(err)
			}
			identity := func(login string) insightstore.ManagementActor {
				t.Helper()
				user, err := writer.sources.accounts.RefreshIdentity(domain.User{LoginName: login})
				if err != nil {
					t.Fatal(err)
				}
				return insightstore.ManagementActor{UserID: user.ID, LoginName: user.LoginName}
			}
			owner, maintainer, viewer, outsider, admin := identity("owner"), identity("maintainer"), identity("viewer"), identity("outsider"), identity("admin")
			if err := writer.sources.accounts.SetUserPlatformRole(admin.UserID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
			project := domain.Project{ID: "project", Name: "Project", OwnerID: owner.UserID, Members: []domain.ProjectMember{
				{UserID: maintainer.UserID, Role: domain.ProjectRoleMaintainer}, {UserID: viewer.UserID, Role: domain.ProjectRoleViewer},
			}}
			if err := writer.sources.projects.PutProject(project); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			source := func(id string) domain.InsightSource {
				return domain.InsightSource{ID: id, ProjectID: project.ID, Name: id, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
			}
			hash := func(id string) string { return insightPayloadDigest([]byte("management fixture " + id)) }
			for _, actor := range []insightstore.ManagementActor{viewer, outsider} {
				if err := manager.CreateInsightSourceForActor(ctx, actor, source("denied"), hash("denied")); !errors.Is(err, errInsightManagementDenied) {
					t.Fatalf("unexpected source management ruling: %v", err)
				}
			}
			for _, check := range []struct {
				actor insightstore.ManagementActor
				id    string
			}{{owner, "owner-source"}, {maintainer, "maintainer-source"}, {admin, "admin-source"}} {
				if err := manager.CreateInsightSourceForActor(ctx, check.actor, source(check.id), hash(check.id)); err != nil {
					t.Fatalf("publish source for the current actor: %v", err)
				}
			}
			if err := writer.sources.CreateInsightSource(source("unscoped"), hash("unscoped")); !errors.Is(err, errInsightManagementUnavailable) {
				t.Fatalf("actor-free source creation remained possible: %v", err)
			}
			if rows, err := manager.InsightSourcesForActor(ctx, owner, project.ID); err != nil || len(rows) != 3 {
				t.Fatalf("authorized roster: %d rows, err=%v", len(rows), err)
			}
			assertInsightManagementRaces(t, ctx, manager, other, project, maintainer, admin, source("delayed"), hash("delayed"), now)
			if err := manager.RevokeInsightSourceForActor(ctx, owner, "owner-source", now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := manager.RevokeInsightSourceForActor(ctx, owner, "owner-source", now.Add(time.Second)); err != nil {
				t.Fatalf("authorized revocation replay: %v", err)
			}
			if _, err := other.CommitInsightExecution(ctx, "owner-source", hash("owner-source"), domain.InsightExecution{}); !errors.Is(err, insightstore.ErrNotFound) {
				t.Fatalf("revoked source reached native intake: %v", err)
			}
		})
	}
}

func assertInsightManagementRaces(t *testing.T, ctx context.Context, manager *InsightManagementRepo, peer *InsightExecutionWriter,
	project domain.Project, maintainer, admin insightstore.ManagementActor, delayed domain.InsightSource, hash string, now time.Time,
) {
	// Retain this helper's exact assertion locations in the sanitized CI receipt.
	a := manager.authority
	prepare := func(actor insightstore.ManagementActor, row insightSourceRecord, action string, revokedNS int64) insightManagementIntent {
		t.Helper()
		account, project, err := manager.authorize(ctx, project.ID, actor)
		if err != nil {
			t.Fatal(err)
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		intent := insightManagementIntent{Guard: insightManagementGuard{Source: row.source.ID, Project: project.id, Operation: op,
			Account: account.id, AccountEpoch: account.version, ProjectEpoch: project.version},
			SourceEpoch: row.operation, Action: action, RevokedNS: revokedNS}
		if err := a.begin(ctx, intent); err != nil {
			t.Fatal(err)
		}
		return intent
	}
	acquire := func(intent insightManagementIntent) {
		t.Helper()
		g := intent.Guard
		raw, err := json.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.accountSlot(g.Account).acquire(ctx, g.AccountEpoch, raw); err != nil {
			t.Fatal(err)
		}
		if err := a.projectSlot(g.Project).acquire(ctx, g.ProjectEpoch, raw); err != nil {
			t.Fatal(err)
		}
	}
	assertAborted := func(intent insightManagementIntent, row insightSourceRecord) {
		t.Helper()
		command, found, err := a.command(ctx, row.source.ID)
		if err != nil || !found || command.intent != intent || command.state != insightManagementAborted || !command.cleaned {
			t.Fatalf("interrupted command was not durably fenced: %+v %t %v", command, found, err)
		}
		if err := a.commit(ctx, intent, row); !errors.Is(err, errInsightManagementChanged) {
			t.Fatalf("delayed source authority write survived cancellation: %v", err)
		}
		if err := a.apply(ctx, intent, row); !errors.Is(err, errInsightManagementChanged) {
			t.Fatalf("delayed holder reacquired a released authority: %v", err)
		}
	}
	payload, err := json.Marshal(delayed)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := manager.sources.reserveInsightSource(ctx, delayed, payload, hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.sources.prepareInsightSource(ctx, pending); err != nil {
		t.Fatal(err)
	}

	// Simulate process loss before either guard was installed. Closing the
	// source command and neutralizing the original epochs fences late holders.
	beforeLocks := prepare(admin, pending, "create", 0)
	command, _, err := a.command(ctx, delayed.ID)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := a.abort(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.finish(ctx, terminal); err != nil {
		t.Fatal(err)
	}
	assertAborted(beforeLocks, pending)

	demotion := prepare(admin, pending, "create", 0)
	acquire(demotion)
	if err := peer.sources.accounts.SetUserPlatformRole(admin.UserID, ""); err != nil {
		t.Fatal(err)
	}
	assertAborted(demotion, pending)
	if _, err := peer.sources.InsightSource(delayed.ID); !errors.Is(err, insightstore.ErrNotFound) {
		t.Fatalf("removed administrator could publish a source: %v", err)
	}

	revoke, err := manager.sources.readSource(ctx, "owner-source")
	if err != nil {
		t.Fatal(err)
	}
	// The prior completed create has already released its authority guards.
	removal := prepare(maintainer, revoke, "revoke", now.Add(time.Second).UnixNano())
	acquire(removal)
	liveProject, ok := peer.sources.projects.Project(project.ID)
	if !ok || liveProject.MembersVersion == "" || domain.ProjectMemberRole(liveProject, maintainer.UserID) != domain.ProjectRoleMaintainer {
		t.Fatal("live project must still include the maintainer before applying the competing membership edit")
	}
	liveProject.Members = slices.DeleteFunc(liveProject.Members, func(member domain.ProjectMember) bool {
		return member.UserID == maintainer.UserID
	})
	if err := peer.sources.projects.PutProject(liveProject); err != nil {
		t.Fatalf("remove maintainer using the live membership version: %v", err)
	}
	updated, ok := peer.sources.projects.Project(project.ID)
	if !ok || updated.MembersVersion == liveProject.MembersVersion || domain.ProjectMemberRole(updated, maintainer.UserID) != "" {
		t.Fatal("the competing project write did not clear the maintainer and advance membership authority")
	}
	assertAborted(removal, revoke)
	row, err := peer.sources.InsightSource(revoke.source.ID)
	if err != nil || row.RevokedAt != nil {
		t.Fatalf("removed maintainer revoked a source: %v", err)
	}
}
