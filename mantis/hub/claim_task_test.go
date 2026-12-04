package hub_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

// TestMCPClaimTask_UsesRequestedID_AndRespectsDependencyGate exercises the
// normal MCP entrypoint with two ready tasks and one blocked by a prerequisite.
func TestMCPClaimTask_UsesRequestedID_AndRespectsDependencyGate(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	tasks, err := f.store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "specific", Entries: []hub.ImportEntry{
		{Key: "first", Title: "Higher priority", Priority: 100, Fingerprint: strings.Repeat("b", 64)},
		{Key: "second", Title: "Explicitly selected", Fingerprint: strings.Repeat("c", 64)},
		{Key: "dependent", Title: "Dependent task", Fingerprint: strings.Repeat("d", 64), Dependencies: []string{"first"}},
	}})
	requireNoError(t, err)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	client := connect(t, server.URL, f.token)
	claim := exercise[*hub.Claim](t, client, "claim_task", map[string]string{"project": "demo", "task_id": tasks[1].ID})
	if claim == nil || claim.ID != tasks[1].ID || claim.Token == "" || claim.Attempt != 1 {
		t.Fatal("the Agent did not receive the requested task and its first lease")
	}
	_, err = call[*hub.Claim](ctx, client, "claim_task", map[string]string{"project": "demo", "task_id": tasks[2].ID})
	if code := hub.PublicFault(err).Code; code != "DEPS_UNMET" {
		t.Fatalf("dependent task returned %s, want DEPS_UNMET", code)
	}
	next := exercise[*hub.Claim](t, client, "next_task", hub.ClaimInput{Project: "demo"})
	if next == nil || next.ID != tasks[0].ID {
		t.Fatal("the regular queue did not retain the untouched higher-priority task")
	}

	var response hub.Fault
	f.request(t, http.MethodPost, "/tasks/claim", f.token, map[string]string{"project": "demo", "task_id": claim.ID},
		http.StatusConflict, &response)
	if response.Code != "NOT_CLAIMABLE" {
		t.Fatalf("active lease returned %s, want NOT_CLAIMABLE", response.Code)
	}
}

// TestRESTClaimTask_OnlyOneLease_WhenCompeting exercises independent bearer
// requests to the same task without relying on the candidate queue.
func TestRESTClaimTask_OnlyOneLease_WhenCompeting(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	tasks, err := f.store.ListTasks(ctx, owner, "demo")
	requireNoError(t, err)
	agent, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "competitor"})
	requireNoError(t, err)
	reader, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "viewer", Scope: "read"})
	requireNoError(t, err)
	input := hub.ClaimTaskInput{Project: "demo", TaskID: tasks[0].ID}
	f.request(t, http.MethodPost, "/tasks/claim", reader.Token, input, http.StatusForbidden, nil)

	body, err := json.Marshal(input)
	requireNoError(t, err)
	const contenders = 100
	start := make(chan struct{})
	results := make(chan *httptest.ResponseRecorder, contenders)
	for i := range contenders {
		token := f.token
		if i%2 == 1 {
			token = agent.Token
		}
		go func() {
			<-start
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, hub.APIPrefix+"/tasks/claim", bytes.NewReader(body))
			request.Header.Set("Authorization", "Bearer "+token)
			res := httptest.NewRecorder()
			f.server.ServeHTTP(res, request)
			results <- res
		}()
	}
	close(start)
	winners := 0
	for range contenders {
		result := <-results
		switch result.Code {
		case http.StatusOK:
			var claim hub.Claim
			requireNoError(t, json.Unmarshal(result.Body.Bytes(), &claim))
			if claim.ID != input.TaskID || claim.Attempt != 1 || claim.Token == "" {
				t.Error("winning response did not contain the selected task's only active lease")
			}
			winners++
		case http.StatusConflict:
			var rejected hub.Fault
			requireNoError(t, json.Unmarshal(result.Body.Bytes(), &rejected))
			if rejected.Code != "NOT_CLAIMABLE" {
				t.Errorf("losing claim returned %s, want NOT_CLAIMABLE", rejected.Code)
			}
		default:
			t.Errorf("competing claim returned HTTP %d", result.Code)
		}
	}
	if winners != 1 {
		t.Fatalf("active lease winners = %d, want exactly one", winners)
	}
	page, err := f.store.Events(ctx, owner, input.Project, 0)
	requireNoError(t, err)
	recorded := 0
	for _, event := range page.Items {
		if event.TaskID == input.TaskID && event.Kind == "task_claimed" {
			recorded++
		}
	}
	if recorded != 1 {
		t.Fatalf("claim events = %d, want exactly one", recorded)
	}
}

func TestRESTClaimRequest_ReplaysAcrossConnectionsAndRejectsAnOldLease(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	tasks, err := f.store.ListTasks(ctx, owner, "demo")
	requireNoError(t, err)
	request := map[string]string{"project": "demo", "task_id": tasks[0].ID, "request_id": "stable-claim"}
	var first, last hub.Claim
	f.request(t, http.MethodPost, "/tasks/claim", f.token, request, http.StatusOK, &first)
	f.request(t, http.MethodPost, "/tasks/claim", f.token, request, http.StatusOK, &last)
	if first.Token == "" || first.Token != last.Token || first.ID != last.ID || first.LeaseGeneration != last.LeaseGeneration {
		t.Fatal("retry did not retain the original lease")
	}
	other := map[string]string{"project": "demo", "task_id": "different", "request_id": "stable-claim"}
	var conflict hub.Fault
	f.request(t, http.MethodPost, "/tasks/claim", f.token, other, http.StatusConflict, &conflict)
	if conflict.Code != "CONFLICT" {
		t.Fatalf("different claim under the same key returned %s", conflict.Code)
	}
	f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: first.ID, ClaimToken: first.Token, LeaseGeneration: first.LeaseGeneration},
		RequestID:  "return-task", ToStatus: "todo", Note: "Return the task to the queue.",
	}, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/tasks/claim", f.token, request, http.StatusConflict, &conflict)
	if conflict.Code != "LEASE_LOST" {
		t.Fatalf("old claim replay returned %s", conflict.Code)
	}
}

func TestStorageIdentity_ReportsRealEngineAndProtectsOwnerDetails(t *testing.T) {
	f := newDispatchFixture(t)
	var identity struct {
		Engine        string `json:"engine"`
		EngineVersion string `json:"engine_version"`
		SchemaVersion int    `json:"schema_version"`
		TargetVersion int    `json:"target_version"`
	}
	f.request(t, http.MethodGet, "/storage/identity", f.token, nil, http.StatusForbidden, nil)
	f.request(t, http.MethodGet, "/storage/identity", dispatchOwner, nil, http.StatusOK, &identity)
	if identity.Engine != "sqlite" || !strings.HasPrefix(identity.EngineVersion, "3.") ||
		identity.SchemaVersion < 20 || identity.TargetVersion != identity.SchemaVersion {
		t.Fatalf("invalid runtime storage identity: %+v", identity)
	}
}
