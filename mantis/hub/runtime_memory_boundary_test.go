// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestTeamMemoryQueriesWorkWithoutIndexMaintenance(t *testing.T) {
	backend := &memoryQueryBackend{}
	runtime, err := hub.NewTeamTaskRuntime(t.Context(), backend, "fixture", dispatchOwner, "")
	requireNoError(t, err)
	server := httptest.NewServer(runtime.Handler())
	t.Cleanup(server.Close)

	response := teamMemoryRequest(t, server, dispatchOwner, "/memory/search", `{"project":"demo","text":"BLUEPRINT"}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("catalog-only backend must serve memory search, got HTTP %d", response.StatusCode)
	}
	var records []hub.Memory
	requireNoError(t, json.NewDecoder(response.Body).Decode(&records))
	if len(records) != 1 || records[0].Key != "shared/evidence" || records[0].Body != "Project blueprint" {
		t.Fatalf("REST did not read the authorized record via the query capability: %+v", records)
	}

	session := connect(t, server.URL, dispatchOwner)
	tools, err := session.ListTools(t.Context(), nil)
	requireNoError(t, err)
	names := make(map[string]bool, len(tools.Tools))
	for _, tool := range tools.Tools {
		names[tool.Name] = true
	}
	for _, name := range []string{"memory_search", "memory_list", "memory_export"} {
		if !names[name] {
			t.Errorf("MCP did not advertise %s for a catalog-only backend", name)
		}
	}
	if names["rebuild_memory_search"] {
		t.Error("catalog-only backend advertised index rebuild")
	}
	records, err = call[[]hub.Memory](t.Context(), session, "memory_search", hub.MemoryQuery{Project: "demo", Text: "blueprint"})
	requireNoError(t, err)
	if len(records) != 1 || records[0].Key != "shared/evidence" {
		t.Errorf("MCP search did not return the same visible memory as REST: %+v", records)
	}
	if response := teamMemoryRequest(t, server, dispatchOwner, "/memory/search/rebuild", `{"project":"demo"}`); response.StatusCode != http.StatusNotFound {
		t.Errorf("catalog-only backend mounted index rebuild: HTTP %d", response.StatusCode)
	}
}

func TestTeamMemoryIndexMaintenanceHasIndependentOwnerAccess(t *testing.T) {
	backend := &memoryIndexBackend{}
	runtime, err := hub.NewTeamTaskRuntime(t.Context(), backend, "fixture", dispatchOwner, "")
	requireNoError(t, err)
	server := httptest.NewServer(runtime.Handler())
	t.Cleanup(server.Close)

	response := teamMemoryRequest(t, server, dispatchOwner, "/memory/search/rebuild", `{"project":"demo"}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("index-only backend must serve Owner rebuild, got HTTP %d", response.StatusCode)
	}
	var report hub.MemorySearchIndexReport
	requireNoError(t, json.NewDecoder(response.Body).Decode(&report))
	if report.Project != "demo" || report.Indexed != 1 || report.Generation != 7 {
		t.Errorf("REST rebuild did not return the index capability's report: %+v", report)
	}
	response = teamMemoryRequest(t, server, boundaryMemoryReader, "/memory/search/rebuild", `{"project":"demo"}`)
	if response.StatusCode != http.StatusForbidden {
		t.Errorf("memory reader reached index maintenance: HTTP %d", response.StatusCode)
	}
	response = teamMemoryRequest(t, server, dispatchOwner, "/memory/search", `{"project":"demo","text":"BLUEPRINT"}`)
	if response.StatusCode != http.StatusNotFound {
		t.Errorf("index-only backend mounted memory search: HTTP %d", response.StatusCode)
	}
	client := connect(t, server.URL, dispatchOwner)
	report, err = call[hub.MemorySearchIndexReport](t.Context(), client, "rebuild_memory_search", hub.MemorySearchRebuild{Project: "demo"})
	requireNoError(t, err)
	if report.Indexed != 1 || report.Generation != 7 {
		t.Errorf("MCP rebuild did not return the same report as REST: %+v", report)
	}
	reader := connect(t, server.URL, boundaryMemoryReader)
	tools, err := reader.ListTools(t.Context(), nil)
	requireNoError(t, err)
	for _, tool := range tools.Tools {
		if tool.Name == "rebuild_memory_search" {
			t.Error("memory reader discovered the Owner-only rebuild tool")
		}
	}
}

func teamMemoryRequest(t *testing.T, server *httptest.Server, credential, path, payload string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+hub.APIPrefix+path, strings.NewReader(payload))
	requireNoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+credential)
	response, err := server.Client().Do(req)
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, response.Body.Close()) })
	return response
}

const boundaryMemoryReader = "memory-boundary-fixture-reader-credential"

type memoryBackendIdentity struct {
	hub.TeamTaskRuntimeBackend
}

func (memoryBackendIdentity) BootstrapRuntimeOwner(context.Context, string, string) error { return nil }

func (memoryBackendIdentity) AuthenticateRuntime(_ context.Context, _ string, credential string) (storage.RuntimeActor, error) {
	switch credential {
	case boundaryMemoryReader:
		return storage.RuntimeActor{ID: "reader", Project: "demo", Scope: "read"}, nil
	case dispatchOwner:
		return storage.RuntimeActor{ID: "owner", Owner: true, Scope: "admin"}, nil
	default:
		return storage.RuntimeActor{}, &storage.TaskClaimError{Code: "UNAUTHORIZED"}
	}
}

type memoryQueryBackend struct{ memoryBackendIdentity }

func (*memoryQueryBackend) WalkRuntimeMemoryCatalog(_ context.Context, key storage.ProjectKey, credential string,
	filter storage.MemoryCatalogFilter, visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	if key != (storage.ProjectKey{Tenant: "fixture", Project: "demo"}) || credential != dispatchOwner {
		return &storage.TaskClaimError{Code: "FORBIDDEN", Message: "The request does not match the authorized fixture."}
	}
	if filter.SearchText != "blueprint" {
		return &storage.TaskClaimError{Code: "VALIDATION", Message: "Expected the normalized fixture search term."}
	}
	_, err := visit(storage.RuntimeMemoryRecord{
		MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "project", Key: "shared/evidence", Version: 1},
		Body:      "Project blueprint", Author: "owner", Created: time.Unix(1, 0).UTC(),
	})
	return err
}

type memoryIndexBackend struct{ memoryBackendIdentity }

func (*memoryIndexBackend) RebuildRuntimeMemorySearch(_ context.Context, key storage.ProjectKey,
	credential string) (storage.MemorySearchIndexReport, error) {
	if key != (storage.ProjectKey{Tenant: "fixture", Project: "demo"}) || credential != dispatchOwner {
		return storage.MemorySearchIndexReport{}, &storage.TaskClaimError{Code: "FORBIDDEN"}
	}
	return storage.MemorySearchIndexReport{Project: key.Project, Indexed: 1, Generation: 7}, nil
}
