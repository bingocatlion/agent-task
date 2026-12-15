// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/schedulestore"
)

type mongoSchedulePortalAccount struct {
	ID       int64  `json:"id"`
	Login    string `json:"login"`
	Password string `json:"password"`
}

type mongoSchedulePortalFixture struct {
	ProjectID    string                     `json:"projectId"`
	WorkflowID   string                     `json:"workflowId"`
	WorkflowName string                     `json:"workflowName"`
	RunnerID     string                     `json:"runnerId"`
	RunnerName   string                     `json:"runnerName"`
	Owner        mongoSchedulePortalAccount `json:"owner"`
	Viewer       mongoSchedulePortalAccount `json:"viewer"`
	HistoryID    string                     `json:"historyId"`
	HistoryName  string                     `json:"historyName"`
}

func TestMongoExecutionBinaryProjectSchedulePortal(t *testing.T) {
	requireMongoProjectSchedulePortalFixture(t, "Chromium", false)
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{
		separateWorker: true, issueDispatch: true, projectSchedule: true, projectSchedulePortal: true,
	})
}

func TestMongoExecutionBinaryProjectScheduleTauriPortal(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("the team WKWebView fixture requires macOS")
	}
	requireMongoProjectSchedulePortalFixture(t, "Tauri WKWebView", true)
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{
		separateWorker: true, issueDispatch: true, projectSchedule: true, projectScheduleTauri: true,
	})
}

func requireMongoProjectSchedulePortalFixture(t *testing.T, surface string, tauri bool) {
	t.Helper()
	binaries := []string{"MANTIS_EXECUTION_BIN", "MANTIS_RUNNER_BIN", "MANTIS_HUB_BIN", "MANTIS_PORTAL_BIN"}
	assets := []string{"MANTIS_PORTAL_WEB"}
	if tauri {
		binaries = append(binaries, "MANTIS_PORTAL_NATIVE_DESKTOP")
	} else {
		assets = append(assets, "MANTIS_EXECUTION_PLAYWRIGHT")
	}
	for _, setting := range append(append([]string{"MANTIS_EXECUTION_TEST_MONGODB_URI"}, binaries...), assets...) {
		if os.Getenv(setting) == "" {
			t.Skipf("set %s for the isolated MongoDB v21 %s portal fixture", setting, surface)
		}
	}
	for _, binary := range binaries {
		path := os.Getenv(binary)
		info, err := os.Stat(path)
		if err != nil || !filepath.IsAbs(path) || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("%s must identify an absolute native executable", binary)
		}
	}
	for _, setting := range assets {
		path := os.Getenv(setting)
		if _, err := os.Stat(path); err != nil || !filepath.IsAbs(path) {
			t.Fatalf("%s must identify an existing absolute build asset path", setting)
		}
	}
}

func verifyMongoBinaryProjectSchedulePortal(t *testing.T, primaryURL, peerURL string, viewer *http.Cookie, fixture mongoSchedulePortalFixture, tauri bool) {
	t.Helper()
	config, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute+30*time.Second)
	defer cancel()
	surface, mode := "Chromium", "--mongodb-project-schedules"
	setting := "MANTIS_EXECUTION_PLAYWRIGHT"
	if tauri {
		surface, mode = "Tauri WKWebView", "--mongodb-project-schedules-tauri"
		setting = "MANTIS_PORTAL_NATIVE_DESKTOP"
	}
	browser := exec.CommandContext(ctx, "python3", "-B", "../../e2e/mantis/portal-browser.py", mode,
		os.Getenv("MANTIS_PORTAL_BIN"), os.Getenv("MANTIS_PORTAL_WEB"))
	browser.Cancel = func() error { return browser.Process.Signal(os.Interrupt) }
	browser.WaitDelay = 15 * time.Second
	browser.Env = executionBinaryTestEnv(
		"MANTIS_HUB_BIN="+os.Getenv("MANTIS_HUB_BIN"),
		setting+"="+os.Getenv(setting),
		"PORTAL_EXECUTION_ADDRESS="+primaryURL,
		"PORTAL_PROJECT_SCHEDULE_FIXTURE="+string(config),
	)
	output, err := browser.CombinedOutput()
	raw := string(output)
	safe := strings.NewReplacer(fixture.Owner.Password, "[redacted]", fixture.Viewer.Password, "[redacted]",
		viewer.Value, "[redacted]").Replace(raw)
	if raw != safe {
		t.Fatal("the portal fixture logged a password or session cookie")
	}
	if err != nil {
		t.Fatalf("MongoDB v21 portal %s fixture: %v\n%s", surface, err, safe)
	}
	var receipt struct {
		ProjectID     string `json:"projectId"`
		ScheduleID    string `json:"scheduleId"`
		Version       int64  `json:"version"`
		ScopedHistory bool   `json:"scopedHistory"`
		Skipped       bool   `json:"skipped"`
		ViewerStatus  int    `json:"viewerStatus"`
		WASMSHA256    string `json:"wasmSha256"`
		Surface       string `json:"surface"`
		ScheduleName  string `json:"scheduleName"`
	}
	if err := json.Unmarshal(output, &receipt); err != nil || receipt.ProjectID != fixture.ProjectID || receipt.ScheduleID == "" ||
		receipt.Version != 1 || !receipt.ScopedHistory || !receipt.Skipped || receipt.ViewerStatus != http.StatusForbidden || len(receipt.WASMSHA256) != 64 {
		t.Fatalf("invalid %s project schedule receipt: %s", surface, safe)
	}
	if tauri && (receipt.Surface != "tauri-wkwebview" || receipt.ScheduleName == "") {
		t.Fatal("the acceptance driver did not return a team WKWebView save receipt")
	}
	call := mongoExecutionHTTPCall(t, ctx)
	base := "/api/projects/" + fixture.ProjectID + "/schedule-jobs"
	readSchedule := func(api string) schedulestore.ProjectSchedule {
		t.Helper()
		var definitions []schedulestore.ProjectSchedule
		call(api, http.MethodGet, base, nil, viewer, http.StatusOK, &definitions)
		for _, definition := range definitions {
			if definition.ID == receipt.ScheduleID {
				if definition.Version != 1 || definition.Enabled || definition.ProjectID != fixture.ProjectID ||
					definition.WorkflowID != fixture.WorkflowID || definition.RunnerID != fixture.RunnerID ||
					(tauri && (definition.Name != receipt.ScheduleName || definition.Cron != "15 8 * * 1" || !definition.NextRunAt.IsZero())) {
					t.Fatal("readback changed the disabled Portal schedule, its project, LOOP or Runner")
				}
				return definition
			}
		}
		t.Fatal("the disabled Portal schedule was missing from API readback")
		return schedulestore.ProjectSchedule{}
	}
	peer := readSchedule(peerURL)
	if tauri {
		primary := readSchedule(primaryURL)
		if primary != peer {
			t.Fatal("the two APIs disagreed on the disabled schedule")
		}
		readHistory := func(api string, scheduleID string) []schedulestore.ProjectOccurrence {
			t.Helper()
			var rows []schedulestore.ProjectOccurrence
			call(api, http.MethodGet, base+"/"+scheduleID+"/occurrences", nil, viewer, http.StatusOK, &rows)
			return rows
		}
		history := readHistory(primaryURL, fixture.HistoryID)
		if len(history) != 2 || !slices.Equal(history, readHistory(peerURL, fixture.HistoryID)) ||
			len(readHistory(primaryURL, receipt.ScheduleID)) != 0 || len(readHistory(peerURL, receipt.ScheduleID)) != 0 {
			t.Fatal("the APIs disagreed on the original two history entries or recorded a disabled trigger")
		}
	}
	t.Logf("MongoDB v21 %s receipt and independent peer readback: %s", surface, strings.TrimSpace(safe))
}
