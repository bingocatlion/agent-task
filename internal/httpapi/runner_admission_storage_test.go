// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestPlatformRunnerUsesSelectedAdmissionStorage(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	if _, err := f.s.GrantPlatformAdmin(f.user.LoginName); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SetPlatformRunnerRunLimit(1, f.user.ID); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutRun(domain.Run{ID: "selected-active", Status: "running", CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	e := engine.NewWithExecutionRuntime(f.s, runtime.NewManager(t.TempDir()), nil, nil, engine.ExecutionConfiguration{},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo})
	router := New(f.s, e, tracker.NewService(), "", "")
	request := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := authedRequest(t, httptest.NewRequest(method, "http://localhost/api/runners/"+path, strings.NewReader(body)), f.user)
		req.Header.Set("Origin", "http://localhost")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, rec.Code, rec.Body)
		}
		return rec
	}
	var defaults struct{ PlatformRunner domain.PlatformRunnerStatus }
	rec := request(http.MethodGet, "default", "", http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &defaults); err != nil || defaults.PlatformRunner.RunLimit != domain.DefaultRunnerRunLimit || defaults.PlatformRunner.Load == nil || defaults.PlatformRunner.Load.OccupiedRuns != 1 {
		t.Fatalf("selected defaults and load: %s", rec.Body)
	}
	request(http.MethodPut, "platform/privileged-sandbox", `{"allowed":true}`, http.StatusNoContent)
	rec = request(http.MethodPut, "platform/run-limit", `{"runLimit":0}`, http.StatusOK)
	var status domain.PlatformRunnerStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil || status.RunLimit != 0 || !status.AllowPrivilegedSandbox || !status.CanEditLimit {
		t.Fatalf("updated platform policy: %s", rec.Body)
	}
	if allowed, err := selected.PlatformRunnerPrivilegedSandbox(t.Context()); err != nil || !allowed || selected.PlatformRunnerRunLimit() != 0 {
		t.Fatalf("selected policy not persisted: %v, %v", allowed, err)
	}
	if allowed, err := f.s.PlatformRunnerPrivilegedSandbox(t.Context()); err != nil || allowed || f.s.PlatformRunnerRunLimit() != 1 {
		t.Fatalf("primary policy changed: %v, %v", allowed, err)
	}
}

func TestPersonalRunnerSandboxUsesSelectedRegistry(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	selected := cvAStore(t)
	const id = "runner-sandbox-selected"
	token, digest, err := newRunnerSessionToken()
	if err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Add(time.Hour)
	runner := domain.Runner{ID: id, OwnerUserID: f.user.ID, RunnerVersion: domain.RunnerVersionPrivilegedSandbox,
		Status: domain.RunnerStatusOnline, SessionTokenHash: digest, SessionExpiresAt: &expires}
	if err := selected.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	shadow := runner
	shadow.OwnerUserID, shadow.SessionTokenHash = f.user.ID+1, ""
	if err := f.s.PutRunner(shadow); err != nil {
		t.Fatal(err)
	}
	e := engine.NewWithExecutionConfiguration(f.s, runtime.NewManager(t.TempDir()), nil, nil,
		engine.ExecutionConfiguration{Runners: selected.RunnersRepo})
	router := New(f.s, e, tracker.NewService(), "", "")
	const path = "/api/runners/" + id + "/privileged-sandbox"
	put := func(allowed string, want int) {
		t.Helper()
		req := authedRequest(t, httptest.NewRequest(http.MethodPut, "http://localhost"+path, strings.NewReader(allowed)), f.user)
		req.Header.Set("Origin", "http://localhost")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("set selected Runner policy: HTTP %d %s, want %d", rec.Code, rec.Body, want)
		}
	}
	put(`{"allowed":true}`, http.StatusNoContent)
	rec := requestWithHeaders(t, router, http.MethodGet, "/runners/privileged-sandbox", nil,
		map[string]string{"Authorization": "Bearer " + token})
	var setting struct{ Allowed bool }
	if err := json.Unmarshal(rec.Body.Bytes(), &setting); err != nil || rec.Code != http.StatusOK || !setting.Allowed {
		t.Fatalf("selected Runner session did not see the persisted setting: %d %s", rec.Code, rec.Body)
	}
	runner, _ = selected.Runner(id)
	runner.OwnerUserID = f.user.ID + 1
	if err := selected.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	shadow.OwnerUserID = f.user.ID
	if err := f.s.PutRunner(shadow); err != nil {
		t.Fatal(err)
	}
	put(`{"allowed":false}`, http.StatusForbidden)
	current, _ := selected.Runner(id)
	old, _ := f.s.Runner(id)
	if !current.AllowPrivilegedSandbox || old.AllowPrivilegedSandbox || old.OwnerUserID != f.user.ID {
		t.Fatal("the request mutated a Runner outside its binding")
	}
}
