// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"sync"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

const (
	transferSource = "a-repository-source"
	transferTarget = "z-repository-target"
	transferOther  = "private-repository-target"
)

type transferFixture struct {
	ctx          context.Context
	first, peer  *RepositoriesRepo
	owner, other repositorystore.Actor
}

func testScyllaRepositoryTransfer(t *testing.T) transferFixture {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	open := func(db *gocql.Session) *RepositoriesRepo {
		t.Helper()
		projects, err := OpenProjectsRepo(ctx, db, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		store, err := OpenRepositoriesRepo(ctx, db, keyspace, projects)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	f := transferFixture{ctx: ctx, first: open(session), peer: open(peer)}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	actor := func(login string) repositorystore.Actor {
		t.Helper()
		user, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("create persisted actor: %v", err)
		}
		return repositorystore.Actor{UserID: user.ID}
	}
	f.owner = actor("repository-transfer-owner")
	f.other = actor("repository-transfer-other")
	for _, p := range []domain.Project{
		{ID: transferSource, Name: "Source project", OwnerID: f.owner.UserID},
		{ID: transferTarget, Name: "Target project", OwnerID: f.owner.UserID},
		{ID: transferOther, Name: "Private target", OwnerID: f.other.UserID},
	} {
		if err := f.first.projects.PutProject(p); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f transferFixture) repository(t *testing.T, id string) domain.Repository {
	t.Helper()
	saved, err := f.first.SaveRepository(f.ctx, domain.Repository{
		ID: id, ProjectID: transferSource, Name: "Old repository",
		CloneURL: "https://example.com/team/fixture.git", DefaultBranch: "main",
	}, domain.Repository{}, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	p, found := f.first.projects.Project(transferSource)
	if !found {
		t.Fatal("source project fixture is missing")
	}
	p.DefaultRepositoryID = saved.ID
	if err := f.first.projects.PutProject(p); err != nil {
		t.Fatal(err)
	}
	return saved
}

func (f transferFixture) defaultIs(t *testing.T, projectID, wantID string) {
	t.Helper()
	current, found, err := f.peer.DefaultRepository(f.ctx, projectID)
	if err != nil || found != (wantID != "") || found && (current.ProjectID != projectID || current.ID != wantID) {
		t.Fatalf("default for %q: found=%t err=%v", projectID, found, err)
	}
}

func (f transferFixture) visibleExactly(t *testing.T, id, projectID string) {
	t.Helper()
	if current, found := f.peer.Repository(id); !found || current.ProjectID != projectID {
		t.Fatal("direct lookup did not resolve the authoritative project")
	}
	count := 0
	for _, repo := range f.peer.Repositories() {
		if repo.ID != id {
			continue
		}
		count++
		if repo.ProjectID != projectID {
			t.Fatal("repository list exposed a non-authoritative project")
		}
	}
	if count != 1 {
		t.Fatalf("repository list had %d visible copies, want one", count)
	}
}

func (f transferFixture) projectScope(t *testing.T, projectID string) (projectRecord, repositoryCatalog) {
	t.Helper()
	project, found, err := f.peer.readRepositoryProject(f.ctx, projectID)
	if err != nil || !found {
		t.Fatalf("read project authority %q: %v", projectID, err)
	}
	catalog, err := readRepositoryCatalog(project)
	if err != nil {
		t.Fatal(err)
	}
	return project, catalog
}

func transferExpectError(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if e, ok := apperr.As(err); !ok || e.Kind != kind {
		t.Fatalf("want repository error kind %d, got %v", kind, err)
	}
}

func TestScyllaExecutionRepositoryTransferLifecycle(t *testing.T) {
	f := testScyllaRepositoryTransfer(t)
	original := f.repository(t, "normal-repository-transfer")
	f.defaultIs(t, transferSource, original.ID)
	proposed := original
	proposed.ProjectID = transferOther
	_, err := f.first.SaveRepository(f.ctx, proposed, original, f.owner)
	transferExpectError(t, err, apperr.Forbidden)
	_, err = f.peer.SaveRepository(f.ctx, proposed, original, f.other)
	transferExpectError(t, err, apperr.Forbidden)
	f.visibleExactly(t, original.ID, transferSource)

	proposed.ProjectID, proposed.Name, proposed.DefaultBranch = transferTarget, "Moved repository", "new-target"
	moved, err := f.first.SaveRepository(f.ctx, proposed, original, f.owner)
	if err != nil || moved.ID != original.ID || moved.ProjectID != transferTarget ||
		moved.Name != proposed.Name || moved.DefaultBranch != proposed.DefaultBranch ||
		!moved.CreatedAt.Equal(original.CreatedAt) || !moved.UpdatedAt.After(original.UpdatedAt) {
		t.Fatalf("authorized move failed to preserve identity or apply edit: %v", err)
	}
	f.visibleExactly(t, original.ID, transferTarget)
	f.defaultIs(t, transferSource, "")
	f.defaultIs(t, transferTarget, "")
	source, sourceCatalog := f.projectScope(t, transferSource)
	target, targetCatalog := f.projectScope(t, transferTarget)
	if source.repositoryTransfer != "" || target.repositoryTransfer != "" ||
		sourceCatalog[original.ID].Definition.ID != "" || targetCatalog[original.ID].Definition.ProjectID != transferTarget {
		t.Fatal("completed result left an obsolete live copy or project lock")
	}
	if project, err := source.fullProject(); err != nil || project.DefaultRepositoryID != "" {
		t.Fatalf("old project's stored default was not cleared: %v", err)
	}
	head, found, err := f.peer.currentRepositoryDirectory(f.ctx, original.ID)
	if err != nil || !found || head.moveID == "" || head.scope != targetCatalog[original.ID].Scope {
		t.Fatalf("destination directory scope or receipt missing: %v", err)
	}
	receipt, _, err := f.peer.transferReceipt(f.ctx, original.ID, head.moveID)
	if err != nil || receipt.phase != repositoryTransferCommitted {
		t.Fatalf("expected a terminal commit receipt: %v", err)
	}
	_, err = f.peer.SaveRepository(f.ctx, original, original, f.owner)
	transferExpectError(t, err, apperr.Conflict)
	transferExpectError(t, f.peer.DeleteScopedRepository(f.ctx, original, f.owner), apperr.Conflict)
	_, err = f.peer.SaveRepository(f.ctx, proposed, original, f.owner)
	transferExpectError(t, err, apperr.Conflict)
	f.visibleExactly(t, original.ID, transferTarget)
}

func TestScyllaExecutionRepositoryTransferRecoverBeforePublication(t *testing.T) {
	f := testScyllaRepositoryTransfer(t)
	original := f.repository(t, "pre-publication-repository-transfer")
	proposed := original
	proposed.ProjectID = transferTarget
	receipt, plan, err := f.first.beginRepositoryTransfer(f.ctx, proposed, original, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.stageRepositoryTransfer(f.ctx, receipt, plan, f.owner); err != nil {
		t.Fatal(err)
	}
	f.visibleExactly(t, original.ID, transferSource)
	f.defaultIs(t, transferSource, original.ID)
	f.defaultIs(t, transferTarget, "")
	_, staged := f.projectScope(t, transferTarget)
	if staged[original.ID].Scope != plan.DestinationScope {
		t.Fatal("test did not interrupt with a durable staged target")
	}
	transferExpectError(t, f.peer.DeleteScopedRepository(f.ctx, original, f.other), apperr.Forbidden)
	still, _, err := f.peer.transferReceipt(f.ctx, receipt.id, receipt.recordID)
	if err != nil || still.phase != repositoryTransferPlanned {
		t.Fatal("unauthorized mutation was able to abort the move")
	}

	if err := f.peer.projects.RecoverProjectRepositoryTransfer(f.ctx, transferTarget); err != nil {
		t.Fatal(err)
	}
	aborted, _, err := f.peer.transferReceipt(f.ctx, receipt.id, receipt.recordID)
	if err != nil || aborted.phase != repositoryTransferAborted {
		t.Fatalf("recovery did not persist abort receipt: %v", err)
	}
	_, err = f.first.publishRepositoryTransfer(f.ctx, receipt, plan, f.owner)
	transferExpectError(t, err, apperr.Conflict)
	f.visibleExactly(t, original.ID, transferSource)
	f.defaultIs(t, transferSource, original.ID)
	target, remaining := f.projectScope(t, transferTarget)
	if target.repositoryTransfer != "" || remaining[original.ID].Definition.ID != "" {
		t.Fatal("aborted move retained its destination staging or lock")
	}

	// Reproduce a delayed lock CAS after recovery recorded an abort. The
	// original receipt can still clear that exact marker.
	source, _ := f.projectScope(t, transferSource)
	applied, err := f.first.projects.writeRepositoryTransferMarker(f.ctx, source, repositoryTransferMarker(receipt.id, receipt.recordID))
	if err != nil || !applied {
		t.Fatalf("stage delayed lock: applied=%t err=%v", applied, err)
	}
	if err := f.peer.projects.RecoverProjectRepositoryTransfer(f.ctx, transferSource); err != nil {
		t.Fatal(err)
	}
	if repaired, _ := f.projectScope(t, transferSource); repaired.repositoryTransfer != "" {
		t.Fatal("aborted receipt did not resolve a late lock")
	}
	retryReceipt, retryPlan, err := f.first.beginRepositoryTransfer(f.ctx, proposed, original, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.stageRepositoryTransfer(f.ctx, retryReceipt, retryPlan, f.owner); err != nil {
		t.Fatal(err)
	}
	f.defaultIs(t, transferSource, original.ID)
	if _, err := f.peer.SaveRepository(f.ctx, proposed, original, f.owner); err != nil {
		t.Fatalf("aborted attempt prevented an authorized retry: %v", err)
	}
	if retired, _, err := f.peer.transferReceipt(f.ctx, retryReceipt.id, retryReceipt.recordID); err != nil || retired.phase != repositoryTransferAborted {
		t.Fatalf("normal save retry did not retire the interrupted receipt: %v", err)
	}
	f.visibleExactly(t, original.ID, transferTarget)
}

func TestScyllaExecutionRepositoryTransferRecoverAfterPublication(t *testing.T) {
	f := testScyllaRepositoryTransfer(t)
	original := f.repository(t, "post-publication-repository-transfer")
	proposed := original
	proposed.ProjectID = transferTarget
	receipt, plan, err := f.first.beginRepositoryTransfer(f.ctx, proposed, original, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.stageRepositoryTransfer(f.ctx, receipt, plan, f.owner); err != nil {
		t.Fatal(err)
	}
	committed, err := f.first.publishRepositoryTransfer(f.ctx, receipt, plan, f.owner)
	if err != nil || committed.phase != repositoryTransferCommitted {
		t.Fatalf("publish without cleanup failed: %v", err)
	}
	f.visibleExactly(t, original.ID, transferTarget)
	f.defaultIs(t, transferSource, "")
	source, still := f.projectScope(t, transferSource)
	if p, err := source.fullProject(); err != nil || p.DefaultRepositoryID != original.ID ||
		still[original.ID].Scope != plan.SourceScope || source.repositoryTransfer == "" {
		t.Fatalf("test did not interrupt with durable source cleanup outstanding: %v", err)
	}
	if p, found := f.peer.projects.Project(transferSource); !found || p.DefaultRepositoryID != "" {
		t.Fatal("readable project projection leaked its obsolete raw default during recovery")
	}
	// A regular project edit triggers recovery, then re-reads the current
	// authority before it updates settings.
	if err := f.peer.projects.PutProject(domain.Project{ID: transferSource, Name: "Source after recovery", OwnerID: f.owner.UserID}); err != nil {
		t.Fatal(err)
	}
	source, remaining := f.projectScope(t, transferSource)
	destination, active := f.projectScope(t, transferTarget)
	project, err := source.fullProject()
	if err != nil || project.DefaultRepositoryID != "" || project.Name != "Source after recovery" ||
		source.repositoryTransfer != "" || destination.repositoryTransfer != "" || remaining[original.ID].Definition.ID != "" ||
		active[original.ID].Scope != plan.DestinationScope {
		t.Fatalf("resuming after publication did not clear source/default/locks: %v", err)
	}
	final, _, err := f.peer.transferReceipt(f.ctx, receipt.id, receipt.recordID)
	if err != nil || final.phase != repositoryTransferCommitted || final.op != committed.op || final.version != committed.version {
		t.Fatalf("recovery rewrote the prior commit proof: %v", err)
	}
	if err := f.first.projects.RecoverProjectRepositoryTransfer(f.ctx, transferTarget); err != nil {
		t.Fatal(err)
	}
	f.visibleExactly(t, original.ID, transferTarget)
	f.defaultIs(t, transferSource, "")
}

func TestScyllaExecutionRepositoryTransferPublicationRacesRecovery(t *testing.T) {
	f := testScyllaRepositoryTransfer(t)
	original := f.repository(t, "transfer-race")
	next := original
	next.ProjectID = transferTarget
	receipt, plan, err := f.first.beginRepositoryTransfer(f.ctx, next, original, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.first.stageRepositoryTransfer(f.ctx, receipt, plan, f.owner); err != nil {
		t.Fatal(err)
	}
	begin := make(chan struct{})
	var group sync.WaitGroup
	var commitErr, recoverErr error
	group.Go(func() {
		<-begin
		_, commitErr = f.first.publishRepositoryTransfer(f.ctx, receipt, plan, f.owner)
	})
	group.Go(func() {
		<-begin
		recoverErr = f.peer.projects.RecoverProjectRepositoryTransfer(f.ctx, transferTarget)
	})
	close(begin)
	group.Wait()
	if recoverErr != nil {
		t.Fatal(recoverErr)
	}
	settled, _, err := f.peer.transferReceipt(f.ctx, receipt.id, receipt.recordID)
	if err != nil {
		t.Fatal(err)
	}
	switch settled.phase {
	case repositoryTransferAborted:
		transferExpectError(t, commitErr, apperr.Conflict)
		f.visibleExactly(t, original.ID, transferSource)
		f.defaultIs(t, transferSource, original.ID)
	case repositoryTransferCommitted:
		if commitErr != nil {
			t.Fatalf("commit result differed from terminal receipt: %v", commitErr)
		}
		f.visibleExactly(t, original.ID, transferTarget)
		f.defaultIs(t, transferSource, "")
	default:
		t.Fatalf("competing publication and recovery left nonterminal phase %q", settled.phase)
	}
	for _, id := range []string{transferSource, transferTarget} {
		if p, _ := f.projectScope(t, id); p.repositoryTransfer != "" {
			t.Fatal("competing publication and recovery left a project locked")
		}
	}
}
