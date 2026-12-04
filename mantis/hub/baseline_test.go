package hub_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

// openSQLiteV9 restores the captured rows using the original append-only
// migrations. It leaves the database at v9 for the current binary to upgrade.
func openSQLiteV9(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "baseline.sqlite")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	requireNoError(t, err)
	requireNoError(t, file.Close())
	db, err := sql.Open("sqlite", path)
	requireNoError(t, err)
	defer func() { requireNoError(t, db.Close()) }()
	scripts, err := filepath.Glob("migrations/*.sql")
	requireNoError(t, err)
	if len(scripts) < 9 {
		t.Fatalf("SQLite v9 requires nine original migrations, got %d", len(scripts))
	}
	tx, err := db.BeginTx(t.Context(), nil)
	requireNoError(t, err)
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error(err)
		}
	}()
	for _, script := range scripts[:9] {
		body, err := os.ReadFile(script)
		requireNoError(t, err)
		_, err = tx.ExecContext(t.Context(), string(body))
		requireNoError(t, err)
	}
	data, err := os.ReadFile("testdata/sqlite-v9/rows.sql")
	requireNoError(t, err)
	_, err = tx.ExecContext(t.Context(), string(data))
	requireNoError(t, err)
	_, err = tx.ExecContext(t.Context(), "PRAGMA user_version=9")
	requireNoError(t, err)
	rows, err := tx.QueryContext(t.Context(), "PRAGMA foreign_key_check")
	requireNoError(t, err)
	if rows.Next() {
		t.Error("restored baseline rows violate a foreign key")
	}
	requireNoError(t, rows.Err())
	requireNoError(t, rows.Close())
	requireNoError(t, tx.Commit())
	return path
}

// TestSQLiteV9_PreservesPublishedRESTAndMCP verifies a genuine upgrade and
// allows the current server to add MCP tools while reserving original inputs.
func TestSQLiteV9_PreservesPublishedRESTAndMCP(t *testing.T) {
	var baseline struct {
		Schema int `json:"schema_version"`
		MCP    struct {
			Server struct{ Name string } `json:"server_info"`
			Tools  []struct {
				Name   string
				Schema any `json:"inputSchema"`
			}
		}
		REST map[string]any
	}
	data, err := os.ReadFile("testdata/sqlite-v9/protocol.json")
	requireNoError(t, err)
	requireNoError(t, json.Unmarshal(data, &baseline))
	if baseline.Schema != 9 || len(baseline.MCP.Tools) != 17 || len(baseline.REST) != 4 {
		t.Fatal("the published baseline snapshot is incomplete")
	}

	store, err := hub.Open(openSQLiteV9(t), hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, store.Close()) })
	status, err := store.MigrationStatus(t.Context())
	requireNoError(t, err)
	if status.Version != baseline.Schema {
		t.Fatalf("fixture starts at SQL %d, want %d", status.Version, baseline.Schema)
	}
	requireNoError(t, store.Init(t.Context()))
	requireNoError(t, store.Ready(t.Context()))

	handler, err := hub.NewHandler(store, ownerToken)
	requireNoError(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	session := connect(t, server.URL, ownerToken)
	if got := session.InitializeResult().ServerInfo.Name; got != baseline.MCP.Server.Name {
		t.Fatalf("MCP implementation name = %s, want %s", got, baseline.MCP.Server.Name)
	}
	schemas := make(map[string]any)
	// Role-based discovery distributes the published tool set across these
	// identities. Collect the full public surface without bypassing auth.
	worker := connect(t, server.URL, "synthetic-mantis-worker-fixture-local-only")
	for _, caller := range []*mcp.ClientSession{session, worker} {
		for result, err := range caller.Tools(t.Context(), nil) {
			requireNoError(t, err)
			schemas[result.Name] = result.InputSchema
		}
	}
	for _, want := range baseline.MCP.Tools {
		if got := schemas[want.Name]; !preservesPublishedInputSchema(got, want.Schema) {
			t.Errorf("published MCP tool %q has incompatible input schema: %v", want.Name, got)
		}
	}

	paths := make([]string, 0, len(baseline.REST))
	for path := range baseline.REST {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer "+ownerToken)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != http.StatusOK {
				t.Fatalf("published endpoint returned %d", res.Code)
			}
			var got any
			requireNoError(t, json.Unmarshal(res.Body.Bytes(), &got))
			assertPublishedFields(t, path, got, baseline.REST[path])
		})
	}
}

// preservesPublishedInputSchema allows new optional top-level attributes.
// Published attributes and all constraints, including required fields, must
// still match the captured protocol.
func preservesPublishedInputSchema(actual, expected any) bool {
	got, gotOK := actual.(map[string]any)
	want, wantOK := expected.(map[string]any)
	if !gotOK || !wantOK {
		return reflect.DeepEqual(actual, expected)
	}
	gotProperties, gotOK := got["properties"].(map[string]any)
	wantProperties, wantOK := want["properties"].(map[string]any)
	if !gotOK || !wantOK {
		return reflect.DeepEqual(actual, expected)
	}
	projected := make(map[string]any, len(wantProperties))
	for name := range wantProperties {
		if property, present := gotProperties[name]; present {
			projected[name] = property
		}
	}
	oldSurface := maps.Clone(got)
	oldSurface["properties"] = projected
	return reflect.DeepEqual(oldSurface, want)
}

// assertPublishedFields allows additive response properties while preserving
// the original values, types, array lengths and order checked by SDK callers.
func assertPublishedFields(t *testing.T, field string, got, want any) {
	t.Helper()
	switch expected := want.(type) {
	case map[string]any:
		object, ok := got.(map[string]any)
		if !ok {
			t.Fatalf("%s: expected an object, got %T", field, got)
		}
		for key, value := range expected {
			actual, exists := object[key]
			if !exists {
				t.Errorf("%s.%s: published property removed", field, key)
				continue
			}
			assertPublishedFields(t, field+"."+key, actual, value)
		}
	case []any:
		list, ok := got.([]any)
		if !ok || len(list) != len(expected) {
			t.Fatalf("%s: expected array with %d entries, got %v", field, len(expected), got)
		}
		for i, value := range expected {
			assertPublishedFields(t, field, list[i], value)
		}
	default:
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %#v, want %#v", field, got, want)
		}
	}
}

// TestSQLiteV9Backup_RecoversBeforeUpgrade verifies a backup preserves the
// exact legacy migration history and can be upgraded by the current process.
func TestSQLiteV9Backup_RecoversBeforeUpgrade(t *testing.T) {
	ctx := t.Context()
	src, err := hub.Open(openSQLiteV9(t), hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, src.Close()) })
	legacy, err := src.MigrationStatus(ctx)
	requireNoError(t, err)
	directory := t.TempDir()
	backup := filepath.Join(directory, "snapshot")
	manifest, err := src.Backup(ctx, backup)
	requireNoError(t, err)
	if manifest.SchemaVersion != 9 || len(manifest.Files) != 1 {
		t.Fatalf("backup changed the legacy version or asset set: %+v", manifest)
	}
	restored := filepath.Join(directory, "restored")
	_, err = hub.RestoreSQLiteBundle(ctx, backup, restored)
	requireNoError(t, err)
	copyStore, err := hub.Open(filepath.Join(restored, "mantis.db"), hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, copyStore.Close()) })
	originalVersion, err := copyStore.MigrationStatus(ctx)
	requireNoError(t, err)
	if !reflect.DeepEqual(originalVersion, legacy) {
		t.Fatal("snapshot did not retain the historical migration ledger")
	}
	requireNoError(t, copyStore.Init(ctx))
	requireNoError(t, copyStore.Ready(ctx))
	actor, err := copyStore.Authenticate(ctx, "synthetic-mantis-worker-fixture-local-only", ownerToken)
	requireNoError(t, err)
	tasks, err := copyStore.ListTasks(ctx, actor, actor.Project)
	requireNoError(t, err)
	if len(tasks) == 0 {
		t.Fatal("SQLite v9 snapshot lost its authorized tasks")
	}
}

func TestSQLiteV9UpgradeKeepsPendingApprovalAndLegacyWriteback(t *testing.T) {
	ctx := t.Context()
	path := openSQLiteV9(t)
	writer, err := hub.Open(path, hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, writer.Close()) })
	requireNoError(t, writer.Init(ctx))
	peer, err := hub.Open(path, hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, peer.Close()) })
	owner := hub.Actor{ID: "owner", Owner: true}
	const project, change = "baseline", "golden"
	pending, err := peer.Pending(ctx, owner, project, change)
	requireNoError(t, err)
	if len(pending) != 1 || pending[0].Key != "1.1" || pending[0].SubmissionRevision != 1 {
		t.Fatalf("upgrade did not preserve the original approved work: %+v", pending)
	}
	legacy := pending[0]
	legacy.SubmissionRevision = 0
	count, err := writer.Acknowledge(ctx, owner, hub.SyncInput{Project: project, Change: change, Tasks: []hub.PendingTask{legacy}})
	requireNoError(t, err)
	if count != 1 {
		t.Fatalf("legacy acknowledgement updated %d tasks", count)
	}
	remaining, err := peer.Pending(ctx, owner, project, change)
	requireNoError(t, err)
	if len(remaining) != 0 {
		t.Fatalf("acknowledged work is still pending: %+v", remaining)
	}
	confirmation := hub.SyncInput{Project: project, Change: change, Tasks: pending,
		ConfirmationID: "upgraded-confirmation", FileSHA256: pending[0].Fingerprint}
	for _, instance := range []*hub.Store{peer, writer} {
		count, err := instance.Acknowledge(ctx, owner, confirmation)
		requireNoError(t, err)
		if count != 1 {
			t.Fatalf("keyed acknowledgement returned %d tasks", count)
		}
	}
	receipt, err := peer.GetWritebackReceipt(ctx, owner, project, change, confirmation.ConfirmationID)
	requireNoError(t, err)
	if receipt.Outcome != "confirmed" || !reflect.DeepEqual(receipt.SyncInput, confirmation) {
		t.Fatalf("peer returned a different report: %+v", receipt)
	}
	page, err := peer.Events(ctx, owner, project, 0)
	requireNoError(t, err)
	count = 0
	for _, event := range page.Items {
		if event.TaskID == legacy.TaskID && event.Kind == "spec_synced" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected exactly one writeback event, got %d", count)
	}
}
