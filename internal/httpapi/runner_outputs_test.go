package httpapi

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
	"github.com/go-sql-driver/mysql"
)

func TestValidateRunnerTaskOutputsRejectsEscapingPaths(t *testing.T) {
	for _, bad := range []string{"../x.md", "/etc/passwd", "a/../../x", "a\\..\\x", "."} {
		if msg := validateRunnerTaskOutputs(&domain.RunnerTaskOutputs{Files: map[string]string{bad: "x"}}); msg == "" {
			t.Fatalf("file path %q accepted", bad)
		}
	}
	if msg := validateRunnerTaskOutputs(&domain.RunnerTaskOutputs{Patches: map[string]string{"../svc": "x"}}); msg == "" {
		t.Fatal("patch dir escaping the workspace accepted")
	}
	big := strings.Repeat("x", 1<<20+1)
	if msg := validateRunnerTaskOutputs(&domain.RunnerTaskOutputs{Files: map[string]string{"a.md": big}}); msg == "" {
		t.Fatal("oversized file accepted")
	}
	ok := &domain.RunnerTaskOutputs{Files: map[string]string{"svc/notes.md": "x"}, Patches: map[string]string{"": "p", "svc": "p"}}
	if msg := validateRunnerTaskOutputs(ok); msg != "" {
		t.Fatalf("valid outputs rejected: %s", msg)
	}
}

func TestLegacyRunnerCanCompleteWithMultipleInlineArtifacts(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	eng := engine.New(store, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	handler := New(store, eng, tracker.NewService(), "", "")
	id, session := registerTestRunner(t, handler)
	task := domain.RunnerTask{ID: "legacy-outputs", RunnerID: id, Provider: "mock", Status: domain.RunnerTaskQueued}
	if err := store.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.ClaimRunnerTask(id, []string{"mock"}, time.Now().UTC(), time.Minute, true); !ok || err != nil {
		t.Fatalf("could not claim legacy task: %v", err)
	}
	file := strings.Repeat("x", domain.MaxInlineRunnerArtifactBytes)
	result := requestWithHeaders(t, handler, http.MethodPost, "/api/runners/tasks/"+task.ID+"/complete", map[string]any{
		"status": domain.RunnerTaskSuccess, "outputs": domain.RunnerTaskOutputs{Files: map[string]string{"one.md": file, "two.md": file}},
	}, map[string]string{"Authorization": "Bearer " + session})
	if result.Code != http.StatusOK {
		t.Fatalf("complete: HTTP %d %s", result.Code, result.Body)
	}
	saved, ok := store.RunnerTask(task.ID)
	if !ok || saved.Status != domain.RunnerTaskSuccess || saved.Outputs == nil || saved.Outputs.Files["one.md"] != file || saved.Outputs.Files["two.md"] != file {
		t.Fatal("task did not persist both inline artifacts")
	}
}

func TestRunnerRejectsExpiredAndPriorLeaseWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := repo.OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRunnerRejectsExpiredAndPriorLeaseWrites(t, store)
}

func TestMySQLRunnerRejectsExpiredAndPriorLeaseWrites(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_DSN to a fresh local MySQL fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL fixture DSN")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "127.0.0.1" || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL lease fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	store, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	var tasks int64
	if err := store.DB.Table("runner_tasks").Count(&tasks).Error; err != nil || tasks != 0 {
		t.Fatalf("MySQL fixture must have no existing Runner tasks: %d (%v)", tasks, err)
	}
	testRunnerRejectsExpiredAndPriorLeaseWrites(t, store)
}

func TestPostgresRunnerRejectsExpiredAndPriorLeaseWrites(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_LEASE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_LEASE_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := repo.OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRunnerRejectsExpiredAndPriorLeaseWrites(t, store)
}

func testRunnerRejectsExpiredAndPriorLeaseWrites(t *testing.T, store *repo.Store) {
	t.Helper()
	handler := New(store, engine.New(store, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "")
	runnerID, session := registerTestRunner(t, handler)
	task := domain.RunnerTask{
		ID: "lease-fence", RunnerID: runnerID, Provider: "mock", RunID: "lease-run", MaxAttempts: 2,
		Invocation: &domain.RunnerInvocation{ArtifactTransfer: true, OutputFiles: []string{"proof.txt"}, CodexAPIKey: "test-only-runner-secret"},
	}
	if err := store.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	base := "/runners/tasks"
	event := map[string]any{"events": []domain.RunnerTaskEvent{{Seq: 1, Data: "attempt output"}}}
	request := func(method, path string, body any, attempt int, status int) []byte {
		t.Helper()
		headers := map[string]string{"Authorization": "Bearer " + session}
		if attempt != 0 {
			headers[domain.RunnerTaskAttemptHeader] = strconv.Itoa(attempt)
		}
		res := requestWithHeaders(t, handler, method, base+path, body, headers)
		if res.Code != status {
			t.Fatalf("%s %s (attempt %d) returned %d, want %d: %s", method, path, attempt, res.Code, status, res.Body)
		}
		return res.Body.Bytes()
	}
	upload := func(attempt int, body string, status int) domain.ArtifactBlob {
		t.Helper()
		req := httptest.NewRequest(http.MethodPut, base+"/"+task.ID+"/output-file?path=proof.txt", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+session)
		req.Header.Set(domain.RunnerTaskAttemptHeader, strconv.Itoa(attempt))
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("upload attempt %d: %d, want %d: %s", attempt, res.Code, status, res.Body)
		}
		var blob domain.ArtifactBlob
		if status == http.StatusOK {
			if err := json.Unmarshal(res.Body.Bytes(), &blob); err != nil {
				t.Fatal(err)
			}
		}
		return blob
	}
	claim := func(capable bool, status, generation int) {
		t.Helper()
		result := request(http.MethodPost, "/claim", map[string]any{
			"availableRuntimes": []string{"mock"}, "noWait": true, "supportsTaskAttempt": capable,
		}, 0, status)
		if status == http.StatusOK {
			var reply struct {
				Task domain.RunnerTask `json:"task"`
			}
			if err := json.Unmarshal(result, &reply); err != nil || reply.Task.ID != task.ID || reply.Task.Attempt != generation {
				t.Fatalf("claim response: %s (%v)", result, err)
			}
		}
	}
	taskPath := "/" + task.ID
	rejectOld := func(attempt int) {
		t.Helper()
		request(http.MethodPost, taskPath+"/start", nil, attempt, http.StatusConflict)
		request(http.MethodPost, taskPath+"/lease/renew", nil, attempt, http.StatusConflict)
		request(http.MethodPost, taskPath+"/events", event, attempt, http.StatusConflict)
		request(http.MethodPost, taskPath+"/complete", map[string]any{"result": "old"}, attempt, http.StatusConflict)
		request(http.MethodGet, taskPath+"/control", nil, attempt, http.StatusConflict)
	}
	start := make(chan struct{})
	claims := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			<-start
			claims <- requestWithHeaders(t, handler, http.MethodPost, base+"/claim", map[string]any{
				"availableRuntimes": []string{"mock"}, "noWait": true,
			}, map[string]string{"Authorization": "Bearer " + session})
		}()
	}
	close(start)
	var granted, empty int
	for range 2 {
		res := <-claims
		switch res.Code {
		case http.StatusOK:
			var reply struct {
				Task domain.RunnerTask `json:"task"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &reply); err != nil || reply.Task.ID != task.ID || reply.Task.Attempt != 1 {
				t.Fatalf("concurrent claim returned the wrong task: %v", err)
			}
			granted++
		case http.StatusNoContent:
			empty++
		default:
			t.Fatalf("unexpected concurrent claim status %d: %s", res.Code, res.Body)
		}
	}
	if granted != 1 || empty != 1 {
		t.Fatalf("expected one lease: granted=%d empty=%d", granted, empty)
	}
	request(http.MethodPost, taskPath+"/start", nil, 0, http.StatusOK)
	request(http.MethodPost, taskPath+"/events", event, 0, http.StatusOK)
	first := upload(1, "original", http.StatusOK)
	leased, ok := store.RunnerTask(task.ID)
	if !ok {
		t.Fatal("task not found after claim")
	}
	past := time.Now().UTC().Add(-time.Second)
	leased.LeaseUntil = &past
	if err := store.PutRunnerTask(leased); err != nil {
		t.Fatal(err)
	}
	rejectOld(1)
	upload(1, "late", http.StatusConflict)
	if tasks, err := store.ExpireRunnerTasks(time.Now().UTC()); err != nil || len(tasks) != 1 {
		t.Fatalf("expire task: %d (%v)", len(tasks), err)
	}
	claim(false, http.StatusNoContent, 0)
	claim(true, http.StatusOK, 2)
	rejectOld(0)
	rejectOld(1)
	upload(1, "stale", http.StatusConflict)
	request(http.MethodPost, taskPath+"/start", nil, 2, http.StatusOK)
	request(http.MethodPost, taskPath+"/events", event, 2, http.StatusOK)
	request(http.MethodPost, taskPath+"/events", event, 2, http.StatusOK)
	stored := store.RunnerTaskEvents(task.ID)
	if len(stored) != 2 || stored[0].Seq != 1 || stored[1].Seq <= stored[0].Seq {
		t.Fatalf("both attempts must keep separately resumable events: %+v", stored)
	}
	second := upload(2, "recovered", http.StatusOK)
	if first.ID == second.ID || first.SHA256 == second.SHA256 {
		t.Fatal("a retry reused the previous attempt's artifact")
	}
	complete := func(blob domain.ArtifactBlob, status int) {
		t.Helper()
		request(http.MethodPost, taskPath+"/complete", map[string]any{
			"result": "recovered", "outputs": domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{"proof.txt": blob}},
		}, 2, status)
	}
	complete(first, http.StatusBadRequest)
	complete(second, http.StatusOK)
	rejectOld(1)
	final, ok := store.RunnerTask(task.ID)
	if !ok || final.Status != domain.RunnerTaskSuccess || final.Result != "recovered" || final.Outputs.FileBlobs["proof.txt"] != second {
		t.Fatal("the current attempt's result was not preserved")
	}
	if final.Invocation == nil || final.Invocation.CodexAPIKey != "" || final.LeaseOwner != "" || final.LeaseUntil != nil {
		t.Fatal("terminal task retained its credential or lease")
	}
}
