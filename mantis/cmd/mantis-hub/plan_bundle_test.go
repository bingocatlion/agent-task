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
	for _, scenario := range []string{"disconnected response", "invalid acknowledgement"} {
		t.Run(scenario, func(t *testing.T) { testCLIPlanBundleRecovery(t, scenario == "invalid acknowledgement") })
	}
}

func testCLIPlanBundleRecovery(t *testing.T, invalidAcknowledgment bool) {
	t.Helper()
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
	sqlitePath := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := hub.Open(sqlitePath, hub.Options{})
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
	peer, err := hub.Open(sqlitePath, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	peerHandler, err := hub.NewHandler(peer, key)
	if err != nil {
		t.Fatal(err)
	}
	type interruptedPost struct {
		attempts atomic.Int32
		original atomic.Value
	}
	interruptions := map[string]*interruptedPost{
		"/openspec/stages": {}, "/openspec/stages/files": {},
		"/openspec/stages/preview": {}, "/openspec/import/apply": {}, "/openspec/import/preview": {},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, hub.APIPrefix)
		step := interruptions[path]
		if r.Method != http.MethodPost || step == nil || step.attempts.Load() >= 2 {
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
		var scope struct {
			Change string `json:"change"`
			Bundle struct {
				Change string `json:"change"`
			} `json:"bundle"`
			RequestID string `json:"request_id"`
		}
		if err := json.Unmarshal(body, &scope); err != nil {
			t.Errorf("read %s scope: %v", path, err)
			return
		}
		if path == "/openspec/import/preview" {
			if scope.Change != "bundle" {
				handler.ServeHTTP(w, r)
				return
			}
			if scope.RequestID != "original-cli-preview" {
				t.Errorf("CLI sent the wrong preview request ID: %q", scope.RequestID)
			}
		} else if scope.Change != "large" && scope.Bundle.Change != "large" {
			handler.ServeHTTP(w, r)
			return
		}
		if path == "/openspec/stages" && scope.RequestID == "" {
			t.Error("CLI staging requires a stable request ID")
		}
		if step.attempts.Add(1) == 2 {
			if step.original.Load() != string(body) {
				t.Errorf("CLI changed %s parameters after a lost response", path)
			}
			peerHandler.ServeHTTP(w, r)
			return
		}
		step.original.Store(string(body))
		committed := httptest.NewRecorder()
		handler.ServeHTTP(committed, r)
		if committed.Code != http.StatusOK {
			t.Errorf("%s did not commit: %d %s", path, committed.Code, committed.Body.String())
			w.WriteHeader(committed.Code)
			return
		}
		if invalidAcknowledgment {
			var acknowledgment map[string]any
			if err := json.Unmarshal(committed.Body.Bytes(), &acknowledgment); err != nil {
				t.Errorf("decode original %s acknowledgment: %v", path, err)
				return
			}
			switch path {
			case "/openspec/stages":
				delete(acknowledgment, "stage_id")
			case "/openspec/stages/files":
				acknowledgment["sha256"] = strings.Repeat("a", 64)
			case "/openspec/stages/preview":
				acknowledgment["manifest_sha256"] = strings.Repeat("b", 64)
			case "/openspec/import/preview":
				delete(acknowledgment, "expected_plan_version")
			case "/openspec/import/apply":
				acknowledgment["import_id"] = "import_another_preview"
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(acknowledgment); err != nil {
				t.Errorf("write invalid %s acknowledgment: %v", path, err)
			}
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
	if err := command(ctx, "import", append(args, "-dry-run", "-import-request-id", "original-cli-preview")); err != nil {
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
	if pending, err := store.ListDocuments(ctx, owner, hub.DocumentScope{Project: "demo", Change: "large"}); hub.PublicFault(err).Code != "NOT_FOUND" || len(pending) != 0 {
		t.Fatalf("staged file upload exposed documents before application: %+v %v", pending, err)
	}
	if err := command(ctx, "import", large); err != nil {
		t.Fatal(err)
	}
	for path, step := range interruptions {
		if attempts := step.attempts.Load(); attempts != 2 {
			t.Fatalf("expected one exact retry of %s, got %d attempts", path, attempts)
		}
	}
	if documents, err := store.ListDocuments(ctx, owner, hub.DocumentScope{Project: "demo", Change: "large"}); err != nil || len(documents) != len(files)+3 {
		t.Fatalf("large staged bundle did not publish in full: %+v %v", documents, err)
	}
	if history, err := peer.PlanImportHistory(ctx, owner, hub.PlanImportHistoryInput{Project: "demo", Change: "large"}); err != nil ||
		len(history) != 1 || history[0].PublishedVersion != 1 {
		t.Fatalf("replayed publication did not retain one plan version: %+v %v", history, err)
	}
	events, err := peer.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	publications := 0
	stages := 0
	for _, event := range events.Items {
		switch event.Kind {
		case "plan_imported":
			publications++
		case "plan_stage_started":
			stages++
		}
	}
	if publications != 2 || stages != 1 {
		t.Fatalf("expected one stage event and two publication events, got %d and %d", stages, publications)
	}
}
