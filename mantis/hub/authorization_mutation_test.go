package hub

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestClaim_RejectsCachedRole_WhenScopeChangesBeforeTransaction models a
// request already authenticated before an Agent's write privilege is removed.
func TestClaim_RejectsCachedRole_WhenScopeChangesBeforeTransaction(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "synthetic-hub-scope-fence-owner-local-only"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.Import(ctx, owner, ImportInput{Project: "demo", Change: "test", Entries: []ImportEntry{
		{Key: "1.1", Title: "Ready", Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, agent.Token, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "UPDATE agents SET scope='read' WHERE id=?", agent.ID); err != nil {
		t.Fatal(err)
	}

	result, err := store.ClaimTask(ctx, actor, ClaimTaskInput{Project: "demo", TaskID: tasks[0].ID})
	if PublicFault(err).Code != "UNAUTHORIZED" || result != nil {
		t.Fatal("an already authenticated Agent used write access after the scope change")
	}
	current, err := store.GetTask(ctx, owner, "demo", tasks[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != "todo" || current.Attempt != 0 {
		t.Fatalf("rejected claim changed status %s or attempt %d", current.Status, current.Attempt)
	}
}

func TestProjectReadsRejectAnIdentityRevokedBeforeItsDatabaseSnapshot(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "read-fence.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "isolated-user-for-project-read-fence"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	const project, change = "demo", "review-plan"
	if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.Import(ctx, owner, ImportInput{Project: project, Change: change, Entries: []ImportEntry{
		{Key: "1.1", Title: "Review test evidence", Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := store.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://git.example.test/team/review.git"})
	if err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Reviewer observer", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	cached, err := store.Authenticate(ctx, issued.Token, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	taskID := tasks[0].ID
	checks := []struct {
		name string
		read func(Actor) error
	}{
		{"projects", func(actor Actor) error { _, err := store.Projects(ctx, actor); return err }},
		{"tasks", func(actor Actor) error { _, err := store.ListTasks(ctx, actor, project); return err }},
		{"task details", func(actor Actor) error { _, err := store.GetTask(ctx, actor, project, taskID); return err }},
		{"event history", func(actor Actor) error { _, err := store.Events(ctx, actor, project, 0); return err }},
		{"plan list", func(actor Actor) error { _, err := store.Plans(ctx, actor, project); return err }},
		{"plan details", func(actor Actor) error {
			_, err := store.getChange(ctx, actor, changeRef{Project: project, Change: change})
			return err
		}},
		{"repository list", func(actor Actor) error { _, err := store.ListRepositories(ctx, actor, project); return err }},
		{"repository details", func(actor Actor) error { _, err := store.GetRepository(ctx, actor, project, repo.ID); return err }},
		{"Agent presence", func(actor Actor) error { _, err := store.Agents(ctx, actor, project); return err }},
		{"project dispatches", func(actor Actor) error { _, err := store.ProjectDispatches(ctx, actor, project); return err }},
		{"task dispatch", func(actor Actor) error { _, err := store.TaskDispatch(ctx, actor, project, taskID); return err }},
		{"board snapshot", func(actor Actor) error { _, err := store.SnapshotProject(ctx, actor, project); return err }},
	}
	for _, check := range checks {
		if err := check.read(cached); err != nil {
			t.Fatalf("active credential cannot read %s: %v", check.name, err)
		}
	}
	if err := store.RevokeAgent(ctx, owner, issued.ID); err != nil {
		t.Fatal(err)
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if err := check.read(cached); err == nil || PublicFault(err).Code != "UNAUTHORIZED" {
				t.Fatalf("cached identity after committed revocation returned %v", err)
			}
			if err := check.read(owner); err != nil {
				t.Fatalf("revocation blocked the Owner: %v", err)
			}
		})
	}
}
