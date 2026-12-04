// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestRuleSetMigration_KeepsLegacyRulesAndRollsBackIncompleteRelease(t *testing.T) {
	// Given a SQL 25 database with a published flat rule and a project pin.
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "rules-v25.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 25
	before, err := store.applyMigrations(ctx, scripts[:previousVersion])
	if err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "legacy"}); err != nil {
		t.Fatal(err)
	}
	legacy, err := store.PublishRule(ctx, owner, RuleInput{Slug: "legacy-review", Body: "Original flat rule"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindRule(ctx, owner, RuleBinding{Project: "legacy", Slug: legacy.Slug, Version: &legacy.Version}); err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 26 || len(after.History) < 26 || !slices.Equal(after.History[:previousVersion], before.History) {
		t.Fatalf("SQL 25 audit did not survive the upgrade: %+v %v", after, err)
	}
	if _, err := store.CreateRuleSet(ctx, owner, RuleSetInput{Slug: "shared", Name: "Global rules", Global: true}); err != nil {
		t.Fatal(err)
	}
	zero := 0
	if _, err := store.PutRuleFile(ctx, owner, RuleFileInput{RuleSet: "shared", LogicalPath: "release.md", Body: "Global published content", ExpectedVersion: &zero}); err != nil {
		t.Fatal(err)
	}
	exec := func(stmt string) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TRIGGER reject_rule_event BEFORE INSERT ON events WHEN NEW.kind='rule.released'
		BEGIN SELECT RAISE(ABORT,'fixture rejection of audit write'); END`)

	// When the new release cannot record its audit event.
	input := RuleSetReleaseInput{RuleSet: "shared", ExpectedRelease: &zero, RequestID: "first-shared-release"}
	if _, err := store.ReleaseRuleSet(ctx, owner, input); err == nil {
		t.Fatal("release succeeded despite a failed audit write")
	}

	// Then neither the receipt nor a partial manifest changes effective rules.
	in := RuleQuery{Project: "legacy", Target: "codex"}
	got, err := store.Rules(ctx, owner, in)
	if err != nil || len(got.Rules) != 1 || got.Rules[0].Version != legacy.Version ||
		!strings.Contains(got.Content, "Original flat rule") || strings.Contains(got.Content, "Global published content") {
		t.Fatalf("incomplete publication changed the old project pin: %+v %v", got, err)
	}
	exec("DROP TRIGGER reject_rule_event")
	first, err := store.ReleaseRuleSet(ctx, owner, input)
	if err != nil || first.Release != 1 {
		t.Fatalf("retry did not publish the original release exactly once: %+v %v", first, err)
	}
	replay, err := store.ReleaseRuleSet(ctx, owner, input)
	if err != nil || replay != first {
		t.Fatalf("release receipt changed after successful retry: %+v %v", replay, err)
	}
	got, err = store.Rules(ctx, owner, in)
	if err != nil || !strings.Contains(got.Content, "Original flat rule") || !strings.Contains(got.Content, "Global published content") {
		t.Fatalf("current renderer did not combine migrated and published rules: %+v %v", got, err)
	}
}

func TestRuleSetMigration_PreservesPublishedSQL26LiteralBodiesAndReceipts(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "rules-v26.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 26
	before, err := store.applyMigrations(ctx, scripts[:previousVersion])
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO projects(id) VALUES('demo')")
	exec("INSERT INTO rule_sets(slug,name,is_global,author,created) VALUES('legacy','Legacy',0,'owner',1000)")
	exec(`INSERT INTO rule_file_versions(slug,logical_path,target,version,merge_mode,body,author,created)
		VALUES('legacy','literal.md','all',1,'append','Literal {{ braces }}','owner',1000)`)
	exec(`INSERT INTO rule_set_releases(slug,release,request_id,fingerprint,notes,author,created)
		VALUES('legacy',1,'prior-release',?,'old notes','owner',1000)`, hash("0\x00old notes"))
	exec(`INSERT INTO rule_set_release_files(slug,release,logical_path,target,version)
		VALUES('legacy',1,'literal.md','all',1)`)
	exec("INSERT INTO project_rule_sets(project,slug,pinned_release,priority) VALUES('demo','legacy',1,0)")

	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 27 || len(after.History) < 27 || !slices.Equal(after.History[:previousVersion], before.History) {
		t.Fatalf("SQL 27 did not preserve the SQL 26 history: %+v %v", after, err)
	}
	owner := Actor{ID: "owner", Owner: true}
	out, err := store.Rules(ctx, owner, RuleQuery{Project: "demo"})
	if err != nil || !strings.Contains(out.Content, "Literal {{ braces }}") || len(out.Blocks) != 1 || out.Blocks[0].Sources[0].Release != 1 {
		t.Fatalf("migration changed the previous rendered rules or pin: %+v %v", out, err)
	}
	zero := 0
	prior, err := store.ReleaseRuleSet(ctx, owner, RuleSetReleaseInput{RuleSet: "legacy", ExpectedRelease: &zero,
		RequestID: "prior-release", Notes: "old notes"})
	if err != nil || prior.Release != 1 || prior.CreatedAt.UnixMilli() != 1000 {
		t.Fatalf("migration changed prior release idempotence: %+v %v", prior, err)
	}
}
