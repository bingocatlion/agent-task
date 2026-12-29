// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

const (
	tapdIntegrityProject   = "tapd-integrity"
	tapdIntegrityWorkspace = "12000000"
	tapdIntegrityIteration = "current"
)

func newTAPDIntegrityStore(t *testing.T) *repo.Store {
	t.Helper()
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := store.PutProject(domain.Project{
		ID: tapdIntegrityProject, Name: tapdIntegrityProject,
		TAPDWorkspaceID: tapdIntegrityWorkspace, TAPDIterationID: tapdIntegrityIteration,
	}); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestTAPDScheduledPoolKeepsSameNumberStoryAndBug(t *testing.T) {
	store := newTAPDIntegrityStore(t)
	const story = `{"data":[{"id":"1001","name":"Current story","status":"open"}]}`
	const bug = `{"data":[{"id":"1001","title":"Current bug","status":"new"}]}`
	gateway := mockTAPDTaskGateway(t, func(tool string, _ map[string]any) string {
		if tool == "stories_get" {
			return story
		}
		return bug
	})
	t.Cleanup(gateway.Close)
	svc := NewService()
	svc.Configure(domain.SyncConfig{TAPDMCPURL: gateway.URL})
	job := domain.ScheduleJob{Source: "tapd", ProjectID: tapdIntegrityProject,
		TAPDWorkspaceID: tapdIntegrityWorkspace, TAPDIterationID: tapdIntegrityIteration}
	want := []string{"tapd-1001", "tapd-12000000-bug-1001"}
	for range 2 {
		count, ids, err := svc.PullScheduleJob(store, job)
		if err != nil || count != 2 || !reflect.DeepEqual(ids, want) {
			t.Fatalf("scheduled sync did not return both types: count=%d ids=%v error=%v", count, ids, err)
		}
	}
	storedStory, storyOK := store.Issue(want[0])
	storedBug, bugOK := store.Issue(want[1])
	if !storyOK || !bugOK || storedStory.Kind != "requirement" || storedBug.Kind != "bug" ||
		storedStory.ProjectID != tapdIntegrityProject || storedBug.ProjectID != tapdIntegrityProject {
		t.Fatalf("typed work items were not persisted in their project: %+v %+v", storedStory, storedBug)
	}
}

func TestTAPDCompletePayloadPreservesRecordWithEmptyResultPhrase(t *testing.T) {
	store := newTAPDIntegrityStore(t)
	gateway := mockTAPDTaskGateway(t, func(tool string, _ map[string]any) string {
		if tool == "stories_get" {
			return `{"data":[{"id":"1001","name":"未找到匹配的需求记录","status":"new"}]}`
		}
		return `{"data":[]}`
	})
	t.Cleanup(gateway.Close)
	svc := NewService()
	svc.Configure(domain.SyncConfig{TAPDMCPURL: gateway.URL})
	if _, err := svc.upsertTAPDStory(store, tapdIntegrityProject, tapdIntegrityWorkspace,
		tapdStory{ID: "1001", Name: "Original title", Status: "new"}, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := svc.PullAll(store); err != nil {
		t.Fatal(err)
	}
	found, ok := store.Issue("tapd-1001")
	if !ok || found.Title != "未找到匹配的需求记录" {
		t.Fatalf("TAPD work item text was interpreted as an empty result: found=%t title=%q", ok, found.Title)
	}
}

type tapdWriteFailureStore struct {
	*repo.Store
	rejectKind string
	rejected   error
}

func (s tapdWriteFailureStore) PutSyncedIssue(issue domain.Issue) error {
	if issue.Kind == s.rejectKind {
		return s.rejected
	}
	return s.Store.PutSyncedIssue(issue)
}

func TestTAPDIncompletePullPreservesExistingHistoryAndReportsFailure(t *testing.T) {
	cases := []struct {
		name, badTool, badPayload, rejectKind, reason string
		exhaustPages                                  bool
	}{
		{name: "story page limit", badTool: "stories_get", exhaustPages: true, reason: "需求列表达到 40 页上限"},
		{name: "bug page limit", badTool: "bugs_get", exhaustPages: true, reason: "缺陷列表达到 40 页上限"},
		{name: "malformed story response", badTool: "stories_get", badPayload: `{"message":"upstream temporarily unavailable"}`, reason: "could not parse TAPD stories response"},
		{name: "malformed bug response", badTool: "bugs_get", badPayload: `{"data":null}`, reason: "could not parse TAPD bugs response"},
		{name: "story persistence", rejectKind: "requirement", reason: "fixture rejected write"},
		{name: "bug persistence", rejectKind: "bug", reason: "fixture rejected write"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := newTAPDIntegrityStore(t)
			svc := NewService()
			const staleID = "tapd-7777"
			if _, err := svc.upsertTAPDStory(base, tapdIntegrityProject, tapdIntegrityWorkspace,
				tapdStory{ID: "7777", Name: "Original local record", Status: "new"}, 0, false); err != nil {
				t.Fatal(err)
			}
			var recovered atomic.Bool
			var pages atomic.Uint64
			gateway := mockTAPDTaskGateway(t, func(tool string, args map[string]any) string {
				if !recovered.Load() && tool == tc.badTool {
					if !tc.exhaustPages {
						return tc.badPayload
					}
					page := int(args["page"].(float64))
					pages.Or(uint64(1) << (page - 1))
					rows := make([]map[string]string, 50)
					for index := range rows {
						rows[index] = map[string]string{"id": fmt.Sprint(10000 + 50*page + index), "name": "Current upstream record"}
					}
					data, _ := json.Marshal(map[string]any{"data": rows})
					return string(data)
				}
				if tool == "stories_get" {
					return `{"data":[{"id":"1001","name":"Current story","status":"open"}]}`
				}
				return `{"data":[{"id":"1002","title":"Current bug","status":"new"}]}`
			})
			t.Cleanup(gateway.Close)
			svc.Configure(domain.SyncConfig{TAPDMCPURL: gateway.URL})
			store := tapdWriteFailureStore{Store: base, rejectKind: tc.rejectKind, rejected: errors.New("fixture rejected write")}
			err := svc.PullAll(store)
			stored, kept := base.Issue(staleID)
			config := base.SyncConfig()
			if err == nil || !strings.Contains(err.Error(), tc.reason) || config.LastSyncStatus != "failed" ||
				!kept || stored.Title != "Original local record" {
				t.Fatalf("incomplete TAPD sync reconciled local history: error=%v status=%q kept=%t title=%q",
					err, config.LastSyncStatus, kept, stored.Title)
			}
			if tc.exhaustPages && pages.Load() != (1<<40)-1 {
				t.Fatalf("did not exhaust all requested pages: %040b", pages.Load())
			}
			recovered.Store(true)
			if err := svc.PullAll(base); err != nil {
				t.Fatalf("complete retry failed: %v", err)
			}
			if _, kept := base.Issue(staleID); kept {
				t.Fatal("complete retry did not reconcile the stale record")
			}
			if cfg := base.SyncConfig(); cfg.LastSyncStatus != "success" || cfg.LastSyncError != "" {
				t.Fatalf("retry did not persist successful status: %+v", cfg)
			}
		})
	}
}
