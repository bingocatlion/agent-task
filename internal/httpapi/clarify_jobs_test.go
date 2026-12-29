package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"github.com/gin-gonic/gin"
)

func TestClarifyStreamUsesStoredOutcomeWhenJobClosesWithoutTerminalEvent(t *testing.T) {
	for _, test := range []struct {
		name     string
		jobError string
		revoked  bool
		terminal string
	}{
		{name: "success", terminal: "done"},
		{name: "canceled", jobError: "clarification canceled", terminal: "error"},
		{name: "permission revoked", revoked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			job := &clarifyJob{done: make(chan struct{}), subs: make(map[chan clarifyJobEvent]struct{})}
			job.publish("thought", map[string]string{"text": "progress before completion"})
			allowed := func() bool {
				if job.finished() {
					return !test.revoked
				}
				if len(job.subs) != 1 {
					t.Fatal("job must complete after a subscriber attaches")
				}
				if test.jobError != "" {
					job.fail(test.jobError)
				} else {
					job.result = map[string]any{"result": "stored clarification"}
				}
				close(job.done)
				return true
			}
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodGet, "/clarify?after=0", nil)
			(&streamHandlers{}).streamClarifyJob(ctx, job, allowed)

			body := recorder.Body.String()
			if !strings.Contains(body, "progress before completion") || len(job.subs) != 0 {
				t.Fatalf("subscriber did not replay progress and detach: %q", body)
			}
			if test.terminal == "" {
				if strings.Contains(body, "event: done") || strings.Contains(body, "event: error") {
					t.Fatalf("revoked subscriber received a terminal event: %q", body)
				}
				return
			}
			payload := test.jobError
			if payload == "" {
				payload = "stored clarification"
			}
			if strings.Count(body, "event: "+test.terminal+"\n") != 1 || !strings.Contains(body, payload) {
				t.Fatalf("unexpected terminal stream: %q", body)
			}
		})
	}
}

func TestIssueClarifyUsesSelectedExecutionStorage(t *testing.T) {
	testIssueClarifySelectedStorage(t, cvAStore(t))
}

func TestIssueClarifyUsesSelectedMySQL(t *testing.T) {
	testIssueClarifySelectedStorage(t, openSelectedMySQLFixture(t))
}

func TestIssueClarifyUsesSelectedPostgres(t *testing.T) {
	testIssueClarifySelectedStorage(t, openSelectedPostgresFixture(t))
}

func testIssueClarifySelectedStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	control := cvAStore(t)
	project := domain.Project{ID: "clarification-selection", Name: "Clarification workspace"}
	for _, store := range []*repo.Store{control, selected} {
		if err := store.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	shadow := domain.Issue{ID: "clarify-selected", ProjectID: project.ID, Title: "Control copy", Status: "backlog"}
	if err := control.PutIssue(shadow); err != nil {
		t.Fatal(err)
	}
	requirement := shadow
	requirement.Title = "Selected requirement"
	if err := selected.PutIssue(requirement); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	execution := engine.New(control, runtime.NewManager(t.TempDir()))
	stores := ExecutionHTTPStorage{Issues: selected.IssuesRepo, Projects: selected.ProjectsRepo}
	handler, background := NewWithNotificationsAndBackground(ctx, control, execution, tracker.NewService(),
		"", "", notification.New(control), BackgroundOptions{ExecutionStorage: stores})
	defer background.Stop()

	request := httptest.NewRequest(http.MethodPost, "/api/issues/clarify-selected/chat-clarify",
		strings.NewReader(`{"message":"Verify this requirement"}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("clarification status = %d: %s", recorder.Code, recorder.Body.String())
	}

	var result struct{ Issue domain.Issue }
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	got, ok := selected.Issue(requirement.ID)
	if !ok || result.Issue.Title != requirement.Title || got.Title != requirement.Title ||
		got.Clarification.Status != domain.ClarificationInProgress || got.Clarification.StartedAt.IsZero() ||
		len(got.Clarification.Questions) == 0 || len(got.Clarification.History) != 2 {
		t.Fatalf("clarification did not persist the selected requirement: %+v", got)
	}
	if original, ok := control.Issue(shadow.ID); !ok || original.Title != shadow.Title ||
		!original.Clarification.StartedAt.IsZero() || len(original.Clarification.History) != 0 {
		t.Fatalf("control requirement was written: %+v", original)
	}
}

func TestIssueClarifyRecoveryPreservesPendingUserTurn(t *testing.T) {
	const projectID, issueID = "resume-clarification", "pending-clarification"
	const followup = "Cover only Linux Runner deployments."
	for _, tc := range []struct {
		name       string
		startup    bool
		newHistory bool
	}{
		{name: "startup_followup", startup: true, newHistory: true},
		{name: "sse_followup", newHistory: true},
		{name: "legacy_startup_without_history", startup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, selected := cvAStore(t), cvAStore(t)
			for _, storage := range []*repo.Store{control, selected} {
				if err := storage.PutProject(domain.Project{ID: projectID, Name: "Clarification recovery"}); err != nil {
					t.Fatal(err)
				}
			}
			shadow := domain.Issue{ID: issueID, ProjectID: projectID, Title: "Control shadow", Status: "backlog"}
			if err := control.PutIssue(shadow); err != nil {
				t.Fatal(err)
			}
			issue := shadow
			issue.Title = "Selected requirement"
			started := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
			issue.Clarification = domain.ClarificationAssessment{Status: domain.ClarificationAnalyzing, StartedAt: started}
			var earlier []domain.ClarificationMessage
			wantMessage := domain.ClarificationKickoff
			if tc.newHistory {
				earlier = []domain.ClarificationMessage{{Role: "user", Content: "Review deployment."}, {Role: "assistant", Content: "Which target?"}}
				wantMessage = followup
				issue.Clarification.History = append(slices.Clone(earlier), domain.ClarificationMessage{Role: "user", Content: wantMessage})
			}
			type recoveredTurn struct {
				issue   domain.Issue
				request chatClarifyRequest
			}
			observed := make(chan recoveredTurn, 2)
			setClarifyExecForTest(func(_ context.Context, input domain.Issue, request chatClarifyRequest, _ func(string, any)) (any, string, map[string]any, error) {
				observed <- recoveredTurn{input, request}
				return nil, `{"ready":false,"summary":"Recovered question","questions":[{"id":"runner","question":"Which Linux Runner version?","options":["Current stable","Previous stable"]}]}`, nil, nil
			})
			t.Cleanup(func() { setClarifyExecForTest(nil) })

			if tc.startup {
				if err := selected.PutIssue(issue); err != nil {
					t.Fatal(err)
				}
			}
			execution := engine.New(control, runtime.NewManager(t.TempDir()))
			stores := ExecutionHTTPStorage{Issues: selected.IssuesRepo, Projects: selected.ProjectsRepo}
			handler, background := NewWithNotificationsAndBackground(t.Context(), control, execution, tracker.NewService(),
				"", "", notification.New(control), BackgroundOptions{ExecutionStorage: stores})
			defer background.Stop()
			if !tc.startup {
				if err := selected.PutIssue(issue); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				attach := httptest.NewRequest(http.MethodGet, "/api/issues/"+issueID+"/chat-clarify", nil).WithContext(ctx)
				attach.Header.Set("Accept", "text/event-stream")
				recorder := newFlushRecorder()
				handler.ServeHTTP(recorder, attach)
				if recorder.Code != http.StatusOK || strings.Count(recorder.Body.String(), "event: done\n") != 1 {
					t.Fatalf("recovered clarification did not deliver one SSE result: %d %s", recorder.Code, recorder.Body)
				}
			}
			var turn recoveredTurn
			select {
			case turn = <-observed:
			case <-time.After(5 * time.Second):
				t.Fatal("pending clarification was not recovered")
			}
			if turn.request.Message != wantMessage || !slices.Equal(turn.request.History, historyToClarify(earlier)) {
				t.Fatalf("recovered pending user turn = %q with %d previous messages, want %q with %d",
					turn.request.Message, len(turn.request.History), wantMessage, len(earlier))
			}
			if turn.issue.Title != issue.Title || !turn.issue.Clarification.StartedAt.Equal(started) {
				t.Fatalf("recovered different requirement or round: %+v", turn.issue)
			}
			wantHistory := append(slices.Clone(earlier), domain.ClarificationMessage{Role: "user", Content: wantMessage})
			deadline := time.Now().Add(5 * time.Second)
			for {
				saved, _ := selected.Issue(issueID)
				if saved.Clarification.Status == domain.ClarificationInProgress {
					history := saved.Clarification.History
					if len(history) != len(wantHistory)+1 || !slices.Equal(history[:len(history)-1], wantHistory) ||
						history[len(history)-1].Role != "assistant" || len(saved.Clarification.Questions) != 1 {
						t.Fatalf("duplicate or missing messages in selected store: %+v", saved.Clarification)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("selected store did not persist the recovered result: %+v", saved.Clarification)
				}
				time.Sleep(15 * time.Millisecond)
			}
			unmodified, _ := control.Issue(issueID)
			if unmodified.Title != shadow.Title || unmodified.Clarification.Status != "" || len(unmodified.Clarification.History) != 0 {
				t.Fatalf("recovery wrote to the control store: %+v", unmodified.Clarification)
			}
		})
	}
}

type clarificationHandoffStore struct {
	issuestore.ContentStore
	once        sync.Once
	issueID     string
	predecessor domain.ClarificationAssessment
	settled     chan struct{}
}

func (store *clarificationHandoffStore) PatchIssue(id string, patch func(*domain.Issue) error) (domain.Issue, error) {
	if id != store.issueID {
		return store.ContentStore.PatchIssue(id, patch)
	}
	var beforeErr error
	first := false
	store.once.Do(func() {
		first = true
		_, beforeErr = store.ContentStore.PatchIssue(id, func(issue *domain.Issue) error {
			issue.Clarification = store.predecessor
			return nil
		})
	})
	if first {
		defer close(store.settled)
	}
	if beforeErr != nil {
		return domain.Issue{}, beforeErr
	}
	return store.ContentStore.PatchIssue(id, patch)
}

func TestIssueClarifyRecoveryDoesNotRestartAChangedRound(t *testing.T) {
	const project, issueID = "handoff-project", "handoff-issue"
	for _, tc := range []struct {
		name       string
		startup    bool
		unfinished bool
	}{
		{name: "startup_after_predecessor_commits", startup: true},
		{name: "attach_after_predecessor_commits"},
		{name: "attach_after_newer_round_replaces_snapshot", unfinished: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, selected := cvAStore(t), cvAStore(t)
			for _, st := range []*repo.Store{control, selected} {
				if err := st.PutProject(domain.Project{ID: project, Name: "Upgrade handoff"}); err != nil {
					t.Fatal(err)
				}
			}
			shadow := domain.Issue{ID: issueID, ProjectID: project, Title: "Control copy", Status: "backlog"}
			if err := control.PutIssue(shadow); err != nil {
				t.Fatal(err)
			}
			issue := shadow
			issue.Title = "Selected copy"
			issue.Clarification = domain.ClarificationAssessment{
				Status: domain.ClarificationAnalyzing, StartedAt: time.Now().UTC().Truncate(time.Millisecond),
				History: []domain.ClarificationMessage{{Role: "user", Content: "Check the existing deployment plan."}},
			}
			latest := issue.Clarification
			latest.Status = domain.ClarificationInProgress
			latest.Summary = "Predecessor persisted its result"
			latest.Questions = []domain.ClarificationQuestion{{ID: "target", Question: "Which deployment target?", Options: []string{"Linux", "macOS"}}}
			latest.History = append(slices.Clone(latest.History), domain.ClarificationMessage{Role: "assistant", Content: latest.Summary})
			if tc.unfinished {
				latest.Status = domain.ClarificationAnalyzing
				latest.History = append(latest.History, domain.ClarificationMessage{Role: "user", Content: "Use only Linux."})
			}
			storage := &clarificationHandoffStore{ContentStore: selected.IssuesRepo, issueID: issueID,
				predecessor: latest, settled: make(chan struct{})}
			var calls atomic.Int32
			setClarifyExecForTest(func(context.Context, domain.Issue, chatClarifyRequest, func(string, any)) (any, string, map[string]any, error) {
				calls.Add(1)
				return nil, `{"ready":false,"summary":"Unexpected duplicate","questions":[{"question":"Duplicate?","options":["Yes","No"]}]}`, nil, nil
			})
			t.Cleanup(func() { setClarifyExecForTest(nil) })
			if tc.startup {
				if err := selected.PutIssue(issue); err != nil {
					t.Fatal(err)
				}
			}
			engine := engine.New(control, runtime.NewManager(t.TempDir()))
			stores := ExecutionHTTPStorage{Issues: storage, Projects: selected.ProjectsRepo}
			handler, background := NewWithNotificationsAndBackground(t.Context(), control, engine, tracker.NewService(),
				"", "", notification.New(control), BackgroundOptions{ExecutionStorage: stores})
			defer background.Stop()
			if !tc.startup {
				if err := selected.PutIssue(issue); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				request := httptest.NewRequest(http.MethodGet, "/api/issues/"+issueID+"/chat-clarify", nil).WithContext(ctx)
				request.Header.Set("Accept", "text/event-stream")
				recorder := newFlushRecorder()
				handler.ServeHTTP(recorder, request)
				if tc.unfinished {
					if recorder.Code != http.StatusConflict {
						t.Fatalf("stale attachment restarted a newer round: %d %s", recorder.Code, recorder.Body)
					}
				} else if recorder.Code != http.StatusOK || strings.Count(recorder.Body.String(), "event: done\n") != 1 ||
					!strings.Contains(recorder.Body.String(), latest.Summary) {
					t.Fatalf("stale attachment missed the predecessor's settled result: %d %s", recorder.Code, recorder.Body)
				}
			}
			select {
			case <-storage.settled:
			case <-time.After(5 * time.Second):
				t.Fatal("recovery did not reach the selected-store handoff boundary")
			}
			got, ok := selected.Issue(issueID)
			if !ok || got.Clarification.Status != latest.Status || got.Clarification.Summary != latest.Summary ||
				!slices.Equal(got.Clarification.History, latest.History) || calls.Load() != 0 {
				t.Fatalf("recovery reopened the replaced snapshot: %+v calls=%d", got.Clarification, calls.Load())
			}
			original, _ := control.Issue(issueID)
			if original.Title != shadow.Title || original.Clarification.Status != "" {
				t.Fatalf("clarification recovery wrote into the control store: %+v", original.Clarification)
			}
		})
	}
}

func TestIssueClarifyDoesNotCrossProjectMove(t *testing.T) {
	control, selected := cvAStore(t), cvAStore(t)
	const oldProject, newProject, issueID = "clarify-old-project", "clarify-new-project", "moving-clarification"
	for _, id := range []string{oldProject, newProject} {
		if err := selected.PutProject(domain.Project{ID: id, Name: id}); err != nil {
			t.Fatal(err)
		}
	}
	issue := domain.Issue{ID: issueID, ProjectID: oldProject, Title: "Move during analysis",
		Clarification: domain.ClarificationAssessment{SessionID: "original-model-session", SessionUserID: 17}}
	if err := selected.PutIssue(issue); err != nil {
		t.Fatal(err)
	}

	started, release := make(chan struct{}), make(chan struct{})
	setClarifyExecForTest(func(ctx context.Context, _ domain.Issue, _ chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		close(started)
		select {
		case <-ctx.Done():
			return nil, "", nil, ctx.Err()
		case <-release:
		}
		emit("thought", map[string]string{"text": "original project analysis"})
		return map[string]any{"ready": true, "summary": "original project conclusion"}, "", nil, nil
	})
	t.Cleanup(func() { setClarifyExecForTest(nil) })

	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	execution := engine.New(control, runtime.NewManager(t.TempDir()))
	stores := ExecutionHTTPStorage{Issues: selected.IssuesRepo, Projects: selected.ProjectsRepo}
	handler, background := NewWithNotificationsAndBackground(ctx, control, execution, nil,
		"", "", notification.New(control), BackgroundOptions{ExecutionStorage: stores})
	defer background.Stop()

	path := "/api/issues/" + issueID + "/chat-clarify"
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"message":"Clarify this requirement"}`)).WithContext(ctx)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		handler.ServeHTTP(recorder, request)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("clarification did not start")
	}
	moved, ok := selected.Issue(issueID)
	if !ok || moved.Clarification.Status != domain.ClarificationAnalyzing {
		t.Fatal("original project did not enter analysis")
	}
	moved.ProjectID = newProject
	if err := selected.PutIssue(moved); err != nil {
		t.Fatal(err)
	}
	cancelled := requestJSON[map[string]bool](t, handler, http.MethodPost, path+"/cancel", nil, http.StatusOK)
	if cancelled["cancelled"] {
		t.Fatal("destination project cancelled the source project's clarification")
	}
	requestJSON[map[string]any](t, handler, http.MethodGet, path, nil, http.StatusConflict)

	close(release)
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("original clarification request did not finish")
	}
	if recorder.Code != http.StatusConflict || strings.Contains(recorder.Body.String(), "original project conclusion") {
		t.Fatalf("original request exposed its result after the move: %d %s", recorder.Code, recorder.Body.String())
	}
	saved, ok := selected.Issue(issueID)
	if !ok || saved.ProjectID != newProject || saved.Clarification.SessionID != "" || saved.Clarification.SessionUserID != 0 ||
		saved.Clarification.Status != domain.ClarificationNeedsUser || saved.Clarification.Summary != "" || len(saved.Clarification.History) != 1 {
		t.Fatalf("the moved issue kept the previous project's active clarification: %+v", saved.Clarification)
	}

	setClarifyExecForTest(nil)
	result := requestJSON[struct{ Issue domain.Issue }](t, handler, http.MethodPost, path,
		map[string]any{"message": "Start a round in the destination project"}, http.StatusOK)
	if result.Issue.ProjectID != newProject || result.Issue.Clarification.Status != domain.ClarificationInProgress ||
		len(result.Issue.Clarification.Questions) == 0 {
		t.Fatalf("the destination could not start a fresh clarification: %+v", result.Issue)
	}
}

func TestIssueClarifyContinuesAfterClientDisconnect(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	setClarifyExecForTest(func(ctx context.Context, issue domain.Issue, request chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		if emit != nil {
			emit("thought", map[string]string{"kind": "thinking", "text": "still going"})
		}
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			t.Fatal("job context was cancelled after the client disconnected")
		}
		parsed := map[string]any{
			"summary":   "请补充验收标准",
			"questions": []any{map[string]any{"id": "q1", "question": "怎么验收？", "options": []any{"接口回归", "手工验收"}, "multiSelect": false}},
			"ready":     false,
		}
		raw, _ := json.Marshal(parsed)
		return parsed, string(raw), map[string]any{"analyzed": false}, nil
	})
	t.Cleanup(func() { setClarifyExecForTest(nil) })

	s, h := clarifyTestServer(t)
	if err := s.PutIssue(domain.Issue{ID: "iss-clarify-bg", ProjectID: "platform", Title: "需要澄清", Description: "短", Kind: "requirement", Status: "backlog", Clarification: domain.ClarificationAssessment{Status: domain.ClarificationNeedsUser}}); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"message": domain.ClarificationKickoff})
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/api/issues/iss-clarify-bg/chat-clarify", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(rec, req)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("clarify job did not start")
	}
	startedIssue, ok := s.Issue("iss-clarify-bg")
	if !ok || startedIssue.Clarification.StartedAt.IsZero() {
		t.Fatalf("clarification start was not persisted: %+v", startedIssue.Clarification)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after client disconnect")
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stored, ok := s.Issue("iss-clarify-bg")
		if ok && stored.Clarification.Status == domain.ClarificationInProgress && len(stored.Clarification.Questions) > 0 {
			if !stored.Clarification.StartedAt.Equal(startedIssue.Clarification.StartedAt) {
				t.Fatalf("clarification start changed after outcome: %+v", stored.Clarification)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	stored, _ := s.Issue("iss-clarify-bg")
	t.Fatalf("job did not persist questions after disconnect: %+v", stored.Clarification)
}

func TestIssueClarifySSEReplayAfterAttach(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	setClarifyExecForTest(func(ctx context.Context, issue domain.Issue, request chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		emit("thought", map[string]string{"kind": "thinking", "text": "replay-me"})
		close(started)
		<-release
		parsed := map[string]any{"summary": "还缺范围", "questions": []any{map[string]any{"id": "q1", "question": "改哪个模块？", "options": []any{"A", "B"}}}, "ready": false}
		raw, _ := json.Marshal(parsed)
		return parsed, string(raw), map[string]any{"analyzed": false}, nil
	})
	t.Cleanup(func() {
		setClarifyExecForTest(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})

	s, h := clarifyTestServer(t)
	if err := s.PutIssue(domain.Issue{ID: "iss-clarify-sse", ProjectID: "platform", Title: "SSE", Kind: "requirement", Status: "backlog"}); err != nil {
		t.Fatal(err)
	}
	startBody, _ := json.Marshal(map[string]any{"message": domain.ClarificationKickoff})
	startReq := httptest.NewRequest(http.MethodPost, "/api/issues/iss-clarify-sse/chat-clarify", bytes.NewReader(startBody))
	startReq.Header.Set("Content-Type", "application/json")
	startRec := httptest.NewRecorder()
	go h.ServeHTTP(startRec, startReq)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("job did not start")
	}
	attach := httptest.NewRequest(http.MethodGet, "/api/issues/iss-clarify-sse/chat-clarify", nil)
	attach.Header.Set("Accept", "text/event-stream")
	attachRec := newFlushRecorder()
	go h.ServeHTTP(attachRec, attach)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(attachRec.Body.String(), "replay-me") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("SSE attach did not replay thought: %s", attachRec.Body.String())
}

func TestIssueClarifySanitizesJSONDumpOptions(t *testing.T) {
	dump := `{"type":"conversation_record","id":"tapd-chat","payload":{"comments":[{"body":"DescribeDomainLastPackageInfo"}]}}`
	setClarifyExecForTest(func(ctx context.Context, issue domain.Issue, request chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		parsed := map[string]any{
			"summary": "查不到套餐时接口返回了参数不合法",
			"questions": []any{
				map[string]any{
					"id":       "q1",
					"question": "查不到套餐时应该返回什么？",
					"options": []any{
						"返回空数据",
						map[string]any{"label": "保持参数不合法错误"},
						dump,
					},
				},
			},
			"ready": false,
		}
		raw, _ := json.Marshal(parsed)
		return parsed, string(raw), map[string]any{"analyzed": false}, nil
	})
	t.Cleanup(func() { setClarifyExecForTest(nil) })

	s, h := clarifyTestServer(t)
	if err := s.PutIssue(domain.Issue{ID: "iss-clarify-json-opt", ProjectID: "platform", Title: "DescribeDomainLastPackageInfo 返回错误", Kind: "requirement", Status: "backlog"}); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"message": domain.ClarificationKickoff})
	req := httptest.NewRequest(http.MethodPost, "/api/issues/iss-clarify-json-opt/chat-clarify", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Parsed map[string]any `json:"parsed"`
		Issue  domain.Issue   `json:"issue"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	assertClarifyOptionsClean(t, payload.Issue.Clarification.Questions)
	rawOpts, _ := payload.Parsed["questions"].([]any)
	if len(rawOpts) != 1 {
		t.Fatalf("parsed questions=%v", payload.Parsed["questions"])
	}
	stored, ok := s.Issue("iss-clarify-json-opt")
	if !ok {
		t.Fatal("issue missing")
	}
	assertClarifyOptionsClean(t, stored.Clarification.Questions)
}

func assertClarifyOptionsClean(t *testing.T, questions []domain.ClarificationQuestion) {
	t.Helper()
	if len(questions) != 1 {
		t.Fatalf("questions=%+v", questions)
	}
	opts := questions[0].Options
	if len(opts) != 2 || opts[0] != "返回空数据" || opts[1] != "保持参数不合法错误" {
		t.Fatalf("options=%v", opts)
	}
	for _, opt := range opts {
		if strings.Contains(opt, "conversation_record") || strings.Contains(opt, "{") {
			t.Fatalf("json dump leaked into option %q", opt)
		}
	}
}

func clarifyTestServer(t *testing.T) (*repo.Store, http.Handler) {
	t.Helper()
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	return s, h
}

type flushRecorder struct{ *httptest.ResponseRecorder }

func newFlushRecorder() *flushRecorder {
	return &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
}

func (f *flushRecorder) Flush() {}

func TestPersistClarifyEmptyQuestionsRejected(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.PutIssue(domain.Issue{
		ID: "iss-mcp-round", ProjectID: "platform", Title: "MCP round", Kind: "requirement", Source: "tapd",
		ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: "202"},
	}); err != nil {
		t.Fatal(err)
	}
	h := &streamHandlers{deps: &deps{repo: s, sync: tracker.NewService()}}
	if _, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-mcp-round", ProjectID: "platform"}, map[string]any{
		"summary":   "正在读 TAPD 原单",
		"questions": []any{},
		"ready":     false,
		"mcpCalls":  []any{map[string]any{"tool": "stories_get"}},
	}, ""); err == nil {
		t.Fatal("empty questions without ready should not persist")
	}
	stored, ok := s.Issue("iss-mcp-round")
	if !ok {
		t.Fatal("issue missing")
	}
	if stored.Clarification.Status == domain.ClarificationReady {
		t.Fatalf("status=%s", stored.Clarification.Status)
	}
}

func TestPersistClarifyReadyPromotesBacklogToTodo(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.PutIssue(domain.Issue{
		ID: "iss-clarify-todo", ProjectID: "platform", Title: "待澄清需求", Kind: "requirement", Status: "backlog",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIssue(domain.Issue{
		ID: "iss-clarify-blocked", ProjectID: "platform", Title: "失败重澄清", Kind: "requirement", Status: "blocked",
	}); err != nil {
		t.Fatal(err)
	}
	h := &streamHandlers{deps: &deps{repo: s, sync: tracker.NewService()}}
	stored, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-clarify-todo", ProjectID: "platform"}, map[string]any{
		"summary": "已确认返回空数据的语义", "questions": []any{}, "ready": true,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != "todo" {
		t.Fatalf("clarified backlog requirement status=%q want todo", stored.Status)
	}
	blocked, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-clarify-blocked", ProjectID: "platform"}, map[string]any{
		"summary": "失败后重新澄清", "questions": []any{}, "ready": true,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if blocked.Status != "blocked" {
		t.Fatalf("clarified in-flight requirement status=%q want blocked (no downgrade)", blocked.Status)
	}
}

func TestPersistClarifyReadyWaitsForUserConfirm(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.PutIssue(domain.Issue{
		ID: "iss-ready-confirm", ProjectID: "platform", Title: "ready", Kind: "requirement", Source: "tapd",
		Description: "原 TAPD 描述",
		ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: "202"},
	}); err != nil {
		t.Fatal(err)
	}
	h := &streamHandlers{deps: &deps{repo: s, sync: tracker.NewService()}}
	stored, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-ready-confirm", ProjectID: "platform"}, map[string]any{
		"summary":   "查不到套餐时应返回空数据",
		"questions": []any{},
		"ready":     true,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Clarification.Status != domain.ClarificationReady {
		t.Fatalf("status=%s", stored.Clarification.Status)
	}
	if stored.Clarification.WriteBackStatus != "pending" {
		t.Fatalf("writeBack=%s want pending", stored.Clarification.WriteBackStatus)
	}
	if !strings.Contains(stored.Description, "原 TAPD 描述") || !strings.Contains(stored.Description, "## Mantis 澄清结论") || !strings.Contains(stored.Description, "查不到套餐时应返回空数据") {
		t.Fatalf("platform description missing conclusion: %q", stored.Description)
	}
	again, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-ready-confirm", ProjectID: "platform"}, map[string]any{
		"summary":   "第二轮结论：返回空数据并记日志",
		"questions": []any{},
		"ready":     true,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(again.Description, "## Mantis 澄清结论") != 1 {
		t.Fatalf("conclusion block should be replaced, not stacked: %q", again.Description)
	}
	if !strings.Contains(again.Description, "第二轮结论：返回空数据并记日志") || strings.Contains(again.Description, "查不到套餐时应返回空数据") {
		t.Fatalf("stale conclusion kept: %q", again.Description)
	}
}

func TestClarifyStreamEventsDropsProtocolJSONThoughts(t *testing.T) {
	line := func(kind, field, text string) string {
		t.Helper()
		b, err := json.Marshal(map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"content": []map[string]any{{"type": kind, field: text}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, dump := range []string{
		line("thinking", "thinking", `{"summary":"x","questions":[],"mcpCalls":[{"tool":"stories_get"}]}`),
		line("text", "text", `{"summary":"x","questions":[],"ready":false}`),
		line("thinking", "thinking", "```json\n{\"mcpCalls\":[]}\n```"),
		line("thinking", "thinking", `先读原单 {"summary":"x","questions":[],"mcpCalls":[]}`),
	} {
		if got := clarifyStreamEvents(dump); len(got) != 0 {
			t.Fatalf("protocol json leaked from %s: %+v", dump, got)
		}
	}
	got := clarifyStreamEvents(line("thinking", "thinking", "正在读 TAPD 原单"))
	if len(got) != 1 || got[0]["text"] != "正在读 TAPD 原单" {
		t.Fatalf("got %+v", got)
	}
	got = clarifyStreamEvents(line("text", "text", "我先看 TAPD 原单和评论"))
	if len(got) != 1 || got[0]["text"] != "我先看 TAPD 原单和评论" {
		t.Fatalf("plain text got %+v", got)
	}
}

func TestPersistClarifyRejectsRawDump(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.PutIssue(domain.Issue{
		ID: "iss-dump", ProjectID: "platform", Title: "dump", Kind: "requirement",
	}); err != nil {
		t.Fatal(err)
	}
	h := &streamHandlers{deps: &deps{repo: s}}
	if _, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-dump", ProjectID: "platform"}, nil, "正在思考\n{\"type\":\"conversation_record\"}"); err == nil {
		t.Fatal("raw dump should not persist")
	}
	stored, ok := s.Issue("iss-dump")
	if !ok {
		t.Fatal("issue missing")
	}
	if stored.Clarification.Summary != "" {
		t.Fatalf("dump leaked into summary %q", stored.Clarification.Summary)
	}
}

func TestPersistClarifyKeepsSessionID(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.PutIssue(domain.Issue{
		ID: "iss-session", ProjectID: "platform", Title: "session", Kind: "requirement",
		Clarification: domain.ClarificationAssessment{SessionID: "af-clarify-1", SessionUserID: 1},
	}); err != nil {
		t.Fatal(err)
	}
	h := &streamHandlers{deps: &deps{repo: s}}
	stored, err := h.persistClarifyOutcome(domain.Issue{ID: "iss-session", ProjectID: "platform"}, map[string]any{
		"summary":   "请补充验收标准",
		"questions": []any{map[string]any{"id": "q1", "question": "怎么验收？", "options": []any{"接口回归", "手工验收"}}},
		"ready":     false,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Clarification.SessionID != "af-clarify-1" {
		t.Fatalf("sessionId=%q", stored.Clarification.SessionID)
	}
	if stored.Clarification.SessionUserID != 1 {
		t.Fatalf("sessionUserId=%d", stored.Clarification.SessionUserID)
	}
	h.rememberClarifySession(domain.Issue{ID: "iss-session", ProjectID: "platform"}, "new-session", 13)
	updated, _ := s.Issue("iss-session")
	if updated.Clarification.SessionID != "new-session" || updated.Clarification.SessionUserID != 13 {
		t.Fatalf("session binding not updated: %+v", updated.Clarification)
	}
	if len(updated.Clarification.History) != len(stored.Clarification.History) || updated.Clarification.Summary != stored.Clarification.Summary {
		t.Fatal("rebinding session must preserve clarification history and summary")
	}
}

func TestComposerClarifyContinuesAfterClientDisconnect(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	setClarifyExecForTest(func(ctx context.Context, issue domain.Issue, request chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		if emit != nil {
			emit("thought", map[string]string{"kind": "thinking", "text": "composer still going"})
		}
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			t.Fatal("composer job context was cancelled after the client disconnected")
		}
		parsed := map[string]any{
			"summary":   "请补充验收标准",
			"questions": []any{map[string]any{"id": "q1", "question": "怎么验收？", "options": []any{"接口回归", "手工验收"}, "multiSelect": false}},
			"ready":     false,
		}
		raw, _ := json.Marshal(parsed)
		return parsed, string(raw), map[string]any{"analyzed": false, "sessionId": "composer-sess"}, nil
	})
	t.Cleanup(func() { setClarifyExecForTest(nil) })

	_, h := clarifyTestServer(t)
	body, _ := json.Marshal(map[string]any{"projectId": "platform", "message": "加个徽章", "jobId": "composer-test-1"})
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/api/chat-clarify", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req = req.WithContext(ctx)
	rec := newFlushRecorder()
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(rec, req)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("composer job did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after client disconnect")
	}
	close(release)
	attach := httptest.NewRequest(http.MethodGet, "/api/chat-clarify?jobId=composer-test-1", nil)
	attach.Header.Set("Accept", "text/event-stream")
	attachRec := newFlushRecorder()
	go h.ServeHTTP(attachRec, attach)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		body := attachRec.Body.String()
		if strings.Contains(body, "请补充验收标准") && strings.Contains(body, `"jobId":"composer-test-1"`) && strings.Contains(body, `"startedAt":"`) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("composer attach did not replay done: %s", attachRec.Body.String())
}

func TestComposerClarifySSEReplayAfterAttach(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	setClarifyExecForTest(func(ctx context.Context, issue domain.Issue, request chatClarifyRequest, emit func(string, any)) (any, string, map[string]any, error) {
		emit("thought", map[string]string{"kind": "thinking", "text": "composer-replay-me"})
		close(started)
		<-release
		parsed := map[string]any{"summary": "还缺范围", "questions": []any{map[string]any{"id": "q1", "question": "改哪个模块？", "options": []any{"A", "B"}}}, "ready": false}
		raw, _ := json.Marshal(parsed)
		return parsed, string(raw), map[string]any{"analyzed": false}, nil
	})
	t.Cleanup(func() {
		setClarifyExecForTest(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})

	_, h := clarifyTestServer(t)
	startBody, _ := json.Marshal(map[string]any{"projectId": "platform", "message": "加徽章", "jobId": "composer-sse-1"})
	startReq := httptest.NewRequest(http.MethodPost, "/api/chat-clarify", bytes.NewReader(startBody))
	startReq.Header.Set("Content-Type", "application/json")
	startReq.Header.Set("Accept", "text/event-stream")
	startRec := newFlushRecorder()
	go h.ServeHTTP(startRec, startReq)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("composer job did not start")
	}
	attach := httptest.NewRequest(http.MethodGet, "/api/chat-clarify?jobId=composer-sse-1", nil)
	attach.Header.Set("Accept", "text/event-stream")
	attachRec := newFlushRecorder()
	go h.ServeHTTP(attachRec, attach)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(attachRec.Body.String(), "composer-replay-me") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("composer SSE attach did not replay thought: %s", attachRec.Body.String())
}
