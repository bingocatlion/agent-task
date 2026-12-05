package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestImportPlanBundle_CLIUsesPreviewAndPublishesAllFiles(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	dir := filepath.Join(root, "openspec", "changes", "bundle")
	files := map[string]string{
		"tasks.md": "- [ ] 1.1 Verify bundle\r\n", "proposal.md": "# Proposal\r\n",
		"design.md": "# Design\n", "specs/example/spec.md": "# Spec\n", "metadata.json": "{\"owner\":\"Project\"}\n",
	}
	for name, content := range files {
		target := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	runGit := func(args ...string) string {
		t.Helper()
		out, err := isolatedGraphGit(ctx, root, args...)
		if err != nil {
			t.Fatalf("set up OpenSpec source fixture: %v", err)
		}
		return strings.TrimSpace(out)
	}
	runGit("init", "-q")
	runGit("remote", "add", "origin", "git@fixture.example:team/app.git")
	runGit("add", "--force", ".")
	runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "OpenSpec")
	revision := runGit("rev-parse", "HEAD")
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.sqlite"), hub.Options{})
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
	const key = "test-plan-bundle-owner-key-acceptance"
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	repository, err := store.LinkRepository(ctx, owner, hub.RepositoryInput{Project: "demo", Remote: "https://fixture.example/team/app.git"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, key)
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	var original atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != hub.APIPrefix+"/openspec/stages" {
			handler.ServeHTTP(w, r)
			return
		}
		attempt := attempts.Add(1)
		if attempt > 2 {
			handler.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read staged import request: %v", err)
			return
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(body))
		var input hub.PlanStageInput
		if err := json.Unmarshal(body, &input); err != nil || input.RequestID == "" {
			t.Errorf("CLI staging requires a stable request ID: %v", err)
		}
		if attempt == 2 {
			if original.Load() != string(body) {
				t.Error("CLI changed its stage request after a lost response")
			}
			handler.ServeHTTP(w, r)
			return
		}
		original.Store(string(body))
		committed := httptest.NewRecorder()
		handler.ServeHTTP(committed, r)
		if committed.Code != http.StatusOK {
			t.Errorf("staged import request did not commit: %d %s", committed.Code, committed.Body.String())
			w.WriteHeader(committed.Code)
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("drop staged import response: %v", err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close staged import response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", key)
	args := []string{"-url", server.URL, "-project", "demo", "-change", "bundle", "-file", filepath.Join(dir, "tasks.md"), "-bundle"}
	if err := command(ctx, "import", append(args, "-dry-run")); err != nil {
		t.Fatal(err)
	}
	if tasks, err := store.ListTasks(ctx, owner, "demo"); err != nil || len(tasks) != 0 {
		t.Fatalf("dry run changed tasks: %+v %v", tasks, err)
	}
	for i := 0; i < 2; i++ {
		if err := command(ctx, "import", args); err != nil {
			t.Fatal(err)
		}
		documents, err := store.ListDocuments(ctx, owner, hub.DocumentScope{Project: "demo", Change: "bundle"})
		if err != nil || len(documents) != len(files) {
			t.Fatalf("import did not publish all documents: %+v %v", documents, err)
		}
		for _, doc := range documents {
			if doc.Version != 1 {
				t.Fatalf("same bundle republished document %+v", doc)
			}
		}
	}
	doc, err := store.GetDocument(ctx, owner, hub.DocumentRef{DocumentScope: hub.DocumentScope{Project: "demo", Change: "bundle"}, Name: "proposal.md"})
	if err != nil || string(doc.Content) != files["proposal.md"] {
		t.Fatalf("published proposal bytes differ: %+v %v", doc, err)
	}
	history, err := store.PlanImportHistory(ctx, owner, hub.PlanImportHistoryInput{Project: "demo", Change: "bundle"})
	if err != nil || len(history) != 1 || history[0].RepositoryID != repository.ID ||
		history[0].SourceCommit != revision || history[0].PublishedVersion != 1 {
		t.Fatalf("import history did not retain inferred Git source and publication: %+v %v", history, err)
	}
	for _, name := range []string{"billing", "notifications", "analytics"} {
		spec := filepath.Join(dir, "specs", name, "spec.md")
		if err := os.MkdirAll(filepath.Dir(spec), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(spec, []byte(strings.Repeat("line\n", 160000)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	large := []string{"-url", server.URL, "-project", "demo", "-change", "large", "-file", filepath.Join(dir, "tasks.md"), "-bundle"}
	if err := command(ctx, "import", append(large, "-dry-run")); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected one retry of staged creation, got %d attempts", attempts.Load())
	}
	if pending, err := store.ListDocuments(ctx, owner, hub.DocumentScope{Project: "demo", Change: "large"}); hub.PublicFault(err).Code != "NOT_FOUND" || len(pending) != 0 {
		t.Fatalf("staged file upload exposed documents before application: %+v %v", pending, err)
	}
	if err := command(ctx, "import", large); err != nil {
		t.Fatal(err)
	}
	if documents, err := store.ListDocuments(ctx, owner, hub.DocumentScope{Project: "demo", Change: "large"}); err != nil || len(documents) != len(files)+3 {
		t.Fatalf("large staged bundle did not publish in full: %+v %v", documents, err)
	}
}
