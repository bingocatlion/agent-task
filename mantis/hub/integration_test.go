package hub_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

const ownerToken = "owner-acceptance-test-84fc504b87c551a2"

type bearerTransport string

func (b bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	request.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(request)
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connect(t *testing.T, address, credential string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "mantis-acceptance", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: address + "/mcp", HTTPClient: &http.Client{Transport: bearerTransport(credential)}, DisableStandaloneSSE: true,
	}, nil)
	requireNoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func call[T any](ctx context.Context, session *mcp.ClientSession, name string, input any) (T, error) {
	var out struct{ Data T }
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: input})
	if err != nil {
		return out.Data, err
	}
	if result.IsError {
		f := new(hub.Fault)
		if content, ok := result.Content[0].(*mcp.TextContent); ok {
			if err := json.Unmarshal([]byte(content.Text), f); err != nil {
				return out.Data, err
			}
		}
		return out.Data, f
	}
	payload, err := json.Marshal(result.StructuredContent)
	if err != nil {
		return out.Data, err
	}
	err = json.Unmarshal(payload, &out)
	return out.Data, err
}

func exercise[T any](t *testing.T, client *mcp.ClientSession, name string, input any) T {
	t.Helper()
	out, err := call[T](t.Context(), client, name, input)
	requireNoError(t, err)
	return out
}

func TestConcurrentAgentHandoffAndOpenSpecWriteback(t *testing.T) {
	ctx := t.Context()
	var clock atomic.Int64
	clock.Store(time.Date(2026, 11, 30, 4, 0, 0, 0, time.UTC).UnixMilli())
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{
		Now: func() time.Time { return time.UnixMilli(clock.Load()) },
	})
	requireNoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	requireNoError(t, store.Init(ctx))
	handler, err := hub.NewHandler(store, ownerToken)
	requireNoError(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	requireNoError(t, err)
	_, err = store.CreateProject(ctx, owner, hub.Project{ID: "mantis", UnblockOn: "review"})
	requireNoError(t, err)
	_, err = store.CreateProject(ctx, owner, hub.Project{ID: "private"})
	requireNoError(t, err)
	a, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "mantis", Name: "Agent A"})
	requireNoError(t, err)
	invite, err := store.CreateEnrollment(ctx, owner, hub.AgentInput{Project: "mantis", Name: "Agent B"})
	requireNoError(t, err)
	b, err := store.Enroll(ctx, hub.EnrollInput{Code: invite.Code, Name: "Agent B"})
	requireNoError(t, err)
	if _, err := store.Enroll(ctx, hub.EnrollInput{Code: invite.Code, Name: "Agent B"}); err == nil {
		t.Fatal("single-use enrollment code accepted twice")
	}
	clients := []*mcp.ClientSession{connect(t, server.URL, a.Token), connect(t, server.URL, b.Token)}
	for i, ag := range []hub.IssuedAgent{a, b} {
		identity := exercise[hub.Actor](t, clients[i], "whoami", hub.PresenceInput{Machine: ag.Name, Model: "test"})
		if identity.ID != ag.ID || ag.Expires.Sub(time.UnixMilli(clock.Load())) != 30*24*time.Hour {
			t.Fatalf("unexpected enrollment identity or expiry: %+v", identity)
		}
	}
	const source = "## A\r\n- [ ] 1.1 First\r\n- [ ] 1.2 Depends on first\r\n\r\n## B\r\n- [ ] 2.1 In parallel\r\n"
	checklist := filepath.Join(t.TempDir(), "tasks.md")
	requireNoError(t, os.WriteFile(checklist, []byte(source), 0600))
	parsed, err := openspecfile.Parse([]byte(source), true)
	requireNoError(t, err)
	entries := make([]hub.ImportEntry, 0, len(parsed))
	for _, item := range parsed {
		entries = append(entries, item.Entry)
	}
	_, err = store.Import(ctx, owner, hub.ImportInput{Project: "mantis", Change: "ada", Goal: "Plan A", Entries: entries})
	requireNoError(t, err)
	query := hub.ClaimInput{Project: "mantis"}
	type result struct {
		client *mcp.ClientSession
		claim  *hub.Claim
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, client := range clients {
		go func() {
			<-start
			claim, err := call[*hub.Claim](ctx, client, "next_task", query)
			results <- result{client, claim, err}
		}()
	}
	close(start)
	first, parallel := <-results, <-results
	requireNoError(t, first.err)
	requireNoError(t, parallel.err)
	if first.claim == nil || parallel.claim == nil || first.claim.ID == parallel.claim.ID {
		t.Fatal("expected two distinct claims")
	}
	if first.claim.SpecKey != "1.1" {
		first, parallel = parallel, first
	}
	if first.claim.SpecKey != "1.1" || parallel.claim.SpecKey != "2.1" || exercise[*hub.Claim](t, parallel.client, "next_task", query) != nil {
		t.Fatal("unsatisfied dependency was claimable")
	}
	lease := func(c *hub.Claim) hub.LeaseInput {
		return hub.LeaseInput{Project: "mantis", TaskID: c.ID, ClaimToken: c.Token}
	}
	oldLease := lease(first.claim)
	firstSnapshot := hub.Snapshot{NextStep: "resume from interface review", Branch: "fixture"}
	saved := exercise[hub.TaskDetail](t, first.client, "save_snapshot", hub.SnapshotInput{LeaseInput: oldLease, Snapshot: firstSnapshot})
	if saved.SnapshotAuthor != first.claim.ClaimedBy {
		t.Fatal("snapshot did not retain its Agent identity")
	}
	doc := hub.DocumentInput{DocumentRef: hub.DocumentRef{DocumentScope: hub.DocumentScope{Project: "mantis", TaskID: first.claim.ID}, Name: "notes.md"}, MediaType: "text/markdown", ClaimToken: oldLease.ClaimToken}
	for _, body := range []string{"First draft", "Second draft"} {
		doc.Content = base64.StdEncoding.EncodeToString([]byte(body))
		exercise[hub.DocumentMeta](t, first.client, "put_document", doc)
	}
	clock.Add(int64((29 * time.Minute) / time.Millisecond))
	exercise[hub.TaskDetail](t, parallel.client, "heartbeat", lease(parallel.claim))
	clock.Add(int64(time.Minute / time.Millisecond))
	reclaimed, err := store.Reap(ctx)
	requireNoError(t, err)
	if reclaimed != 1 {
		t.Fatalf("expired leases = %d, want 1", reclaimed)
	}
	resume := exercise[*hub.Claim](t, parallel.client, "next_task", query)
	if resume == nil || resume.ID != oldLease.TaskID || resume.Attempt != 2 || resume.Snapshot == nil || resume.Snapshot.NextStep != firstSnapshot.NextStep || len(resume.Notes) != 1 || resume.Notes[0].Author != "system" || len(resume.Documents) != 1 || resume.Documents[0].Version != 2 {
		t.Fatalf("unexpected recovery context %+v", resume)
	}
	doc.DocumentRef.Version = 1
	version := exercise[hub.Document](t, parallel.client, "get_document", doc.DocumentRef)
	if string(version.Content) != "First draft" {
		t.Fatalf("unexpected historical document: %s", version.Content)
	}
	_, err = call[hub.DocumentMeta](ctx, first.client, "put_document", doc)
	if hub.PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("old lease wrote a document: %v", err)
	}
	_, err = call[hub.TaskDetail](ctx, first.client, "heartbeat", oldLease)
	if hub.PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("old heartbeat = %v", err)
	}
	in := hub.HandoffInput{LeaseInput: lease(resume), ToStatus: "review", Note: "candidate ready", ClaimNext: true, RequestID: "first-review"}
	handoff := exercise[hub.HandoffResult](t, parallel.client, "handoff", in)
	if handoff.Task.Status != "review" || handoff.Task.Notes[len(handoff.Task.Notes)-1].Body != in.Note || handoff.Next == nil || handoff.Next.SpecKey != "1.2" {
		t.Fatalf("unexpected handoff %+v", handoff)
	}
	queried := exercise[hub.TaskDetail](t, first.client, "get_resume_context", map[string]string{"project": "mantis", "task_id": resume.ID})
	if queried.Status != "review" || queried.Notes[len(queried.Notes)-1].Body != in.Note {
		t.Fatal("task state and handoff note diverged")
	}
	replay := exercise[hub.HandoffResult](t, parallel.client, "handoff", in)
	if replay.Next == nil || replay.Next.Token != handoff.Next.Token {
		t.Fatal("handoff replay changed the next lease")
	}
	_, err = store.Review(ctx, owner, hub.ReviewInput{Project: "mantis", TaskID: resume.ID, Verdict: "reject", Note: "add test"})
	requireNoError(t, err)
	if exercise[*hub.Claim](t, first.client, "next_task", query) != nil {
		t.Fatal("different agent claimed a task reserved for rework")
	}
	rework := exercise[*hub.Claim](t, parallel.client, "next_task", query)
	if rework == nil || rework.ID != resume.ID || rework.ReviewFeedback != "add test" {
		t.Fatalf("rework not prioritized: %+v", rework)
	}
	exercise[hub.HandoffResult](t, parallel.client, "handoff", hub.HandoffInput{LeaseInput: lease(rework), ToStatus: "review", Note: "fixed", RequestID: "rework-review"})
	_, err = store.Review(ctx, owner, hub.ReviewInput{Project: "mantis", TaskID: resume.ID, Verdict: "approve"})
	requireNoError(t, err)
	pending, err := store.Pending(ctx, owner, "mantis", "ada")
	requireNoError(t, err)
	if len(pending) != 1 || pending[0].Key != "1.1" {
		t.Fatalf("unexpected pending writeback: %+v", pending)
	}
	requireNoError(t, os.WriteFile(checklist, []byte(strings.Replace(source, "First", "Edited", 1)), 0600))
	if _, err := openspecfile.Writeback(checklist, pending); err == nil {
		t.Fatal("edited checklist accepted for writeback")
	}
	requireNoError(t, os.WriteFile(checklist, []byte(source), 0600))
	for _, want := range []int{1, 0} {
		n, err := openspecfile.Writeback(checklist, pending)
		requireNoError(t, err)
		if n != want {
			t.Fatalf("writeback changed %d lines, want %d", n, want)
		}
	}
	file, err := os.ReadFile(checklist)
	requireNoError(t, err)
	if string(file) != strings.Replace(source, "[ ]", "[x]", 1) {
		t.Fatalf("unexpected checklist contents %q", file)
	}
	_, err = store.Acknowledge(ctx, owner, hub.SyncInput{Project: "mantis", Change: "ada", Tasks: pending})
	requireNoError(t, err)
	pending, err = store.Pending(ctx, owner, "mantis", "ada")
	requireNoError(t, err)
	if len(pending) != 0 {
		t.Fatalf("acknowledged writeback still pending: %+v", pending)
	}
	_, err = call[*hub.Claim](ctx, clients[0], "next_task", hub.ClaimInput{Project: "private"})
	if hub.PublicFault(err).Code != "FORBIDDEN" || len(exercise[[]hub.Project](t, clients[0], "list_projects", map[string]any{})) != 1 {
		t.Fatal("project boundaries failed")
	}
	requireNoError(t, store.RevokeAgent(ctx, owner, a.ID))
	client := &http.Client{Transport: bearerTransport(a.Token), Timeout: time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+hub.APIPrefix+"/whoami", nil)
	requireNoError(t, err)
	response, err := client.Do(req)
	requireNoError(t, err)
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked bearer returned %d", response.StatusCode)
	}
}

func TestProjectRulesMemoryAndCredentials(t *testing.T) {
	ctx := t.Context()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	requireNoError(t, store.Init(ctx))
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	requireNoError(t, err)
	for _, id := range []string{"a", "b"} {
		_, err := store.CreateProject(ctx, owner, hub.Project{ID: id})
		requireNoError(t, err)
	}
	v1, err := store.PublishRule(ctx, owner, hub.RuleInput{Slug: "team", Body: "write tests"})
	requireNoError(t, err)
	v2, err := store.PublishRule(ctx, owner, hub.RuleInput{Slug: "team", Body: "run tests"})
	requireNoError(t, err)
	_, err = store.BindRule(ctx, owner, hub.RuleBinding{Project: "a", Slug: "team", Version: &v1.Version})
	requireNoError(t, err)
	_, err = store.BindRule(ctx, owner, hub.RuleBinding{Project: "b", Slug: "team"})
	requireNoError(t, err)
	reader, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "a", Name: "Read only", Scope: "read"})
	requireNoError(t, err)
	writer, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "a", Name: "Writer"})
	requireNoError(t, err)
	handler, err := hub.NewHandler(store, ownerToken)
	requireNoError(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	readSession, writeSession := connect(t, server.URL, reader.Token), connect(t, server.URL, writer.Token)
	claude := exercise[hub.EffectiveRules](t, readSession, "get_rules", hub.RuleQuery{Project: "a", Target: "claude"})
	if claude.Filename != "CLAUDE.md" || len(claude.Rules) != 1 || claude.Rules[0].Version != v1.Version {
		t.Fatalf("wrong pinned rule: %+v", claude)
	}
	cursor, err := store.Rules(ctx, owner, hub.RuleQuery{Project: "b", Target: "cursor"})
	requireNoError(t, err)
	if cursor.Filename != ".cursor/rules/mantis.mdc" || len(cursor.Rules) != 1 || cursor.Rules[0].Version != v2.Version || !strings.Contains(cursor.Content, "alwaysApply: true") {
		t.Fatalf("wrong latest rule: %+v", cursor)
	}
	query := hub.MemoryQuery{Project: "a", Scope: "project", Key: "known-issue"}
	input := hub.MemoryInput{MemoryQuery: query, Body: "Diagnose latency. password=fixture-secret"}
	_, err = call[hub.Memory](ctx, readSession, "memory_put", input)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("read token was able to write: %v", err)
	}
	first := exercise[hub.Memory](t, writeSession, "memory_put", input)
	input.Body = "Diagnose latency using the trace API."
	input.ExpectedVersion = &first.Version
	second := exercise[hub.Memory](t, writeSession, "memory_put", input)
	private := hub.MemoryInput{MemoryQuery: hub.MemoryQuery{Project: "a", Scope: "agent", Key: "private"}, Body: "Diagnose latency privately."}
	exercise[hub.Memory](t, writeSession, "memory_put", private)
	visible := exercise[[]hub.Memory](t, readSession, "memory_search", hub.MemoryQuery{Project: "a", Text: "latency"})
	if len(visible) != 1 || visible[0].Author != writer.ID || visible[0].Version != second.Version {
		t.Fatalf("memory scope not applied: %+v", visible)
	}
	versions := exercise[[]hub.Memory](t, readSession, "memory_history", query)
	if len(versions) != 2 || !strings.Contains(versions[1].Body, "[REDACTED]") || strings.Contains(versions[1].Body, "fixture-secret") {
		t.Fatalf("unexpected memory history: %+v", versions)
	}
	updated, err := store.RotateAgent(ctx, owner, writer.ID)
	requireNoError(t, err)
	if updated.ID != writer.ID || updated.Token == writer.Token {
		t.Fatal("rotation did not preserve Agent identity and replace the token")
	}
	_, err = store.Authenticate(ctx, writer.Token, ownerToken)
	if hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("old token survived rotation: %v", err)
	}
	current := connect(t, server.URL, updated.Token)
	if who := exercise[hub.Actor](t, current, "whoami", hub.PresenceInput{}); who.ID != updated.ID {
		t.Fatal("rotated credential returned the wrong identity")
	}
	agents, err := store.Agents(ctx, owner, "a")
	requireNoError(t, err)
	if len(agents) != 2 || agents[0].LastUsed == nil || agents[1].LastUsed == nil {
		t.Fatalf("presence missing usage: %+v", agents)
	}
}

func TestDoneThresholdAllowsOnlyOneWinner(t *testing.T) {
	ctx := t.Context()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	requireNoError(t, store.Init(ctx))
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	requireNoError(t, err)
	_, err = store.CreateProject(ctx, owner, hub.Project{ID: "guard", UnblockOn: "done"})
	requireNoError(t, err)
	entries := []hub.ImportEntry{
		{Key: "first", Title: "Prepare", Fingerprint: strings.Repeat("a", 64)},
		{Key: "last", Title: "Ship", Fingerprint: strings.Repeat("b", 64), Dependencies: []string{"first"}},
	}
	input := hub.ImportInput{Project: "guard", Change: "threshold", Entries: entries}
	_, err = store.Import(ctx, owner, input)
	requireNoError(t, err)
	type result struct {
		claim *hub.Claim
		actor hub.Actor
		err   error
	}
	start := make(chan struct{})
	claims := make(chan result, 2)
	request := hub.ClaimInput{Project: "guard"}
	for _, name := range []string{"A", "B"} {
		issued, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "guard", Name: name})
		requireNoError(t, err)
		actor, err := store.Authenticate(ctx, issued.Token, ownerToken)
		requireNoError(t, err)
		go func() {
			<-start
			claim, err := store.ClaimNext(ctx, actor, request)
			claims <- result{claim, actor, err}
		}()
	}
	close(start)
	one, two := <-claims, <-claims
	requireNoError(t, one.err)
	requireNoError(t, two.err)
	if one.claim == nil {
		one, two = two, one
	}
	if one.claim == nil || one.claim.SpecKey != "first" || two.claim != nil {
		t.Fatal("expected one valid lease until the dependency is done")
	}
	imported, err := store.Import(ctx, owner, input)
	requireNoError(t, err)
	if len(imported) != 2 || imported[0].ID != one.claim.ID || imported[0].Status != "doing" {
		t.Fatalf("reimport did not preserve the active lease: %+v", imported)
	}
	lease := hub.LeaseInput{Project: "guard", TaskID: one.claim.ID, ClaimToken: one.claim.Token}
	_, err = store.Handoff(ctx, one.actor, hub.HandoffInput{LeaseInput: lease, ToStatus: "review", Note: "ready", RequestID: "first-review"})
	requireNoError(t, err)
	before, err := store.ClaimNext(ctx, two.actor, request)
	requireNoError(t, err)
	if before != nil {
		t.Fatal("review unblocked a dependency requiring done")
	}
	_, err = store.Review(ctx, owner, hub.ReviewInput{Project: "guard", TaskID: one.claim.ID, Verdict: "approve"})
	requireNoError(t, err)
	after, err := store.ClaimNext(ctx, two.actor, request)
	requireNoError(t, err)
	if after == nil || after.SpecKey != "last" {
		t.Fatal("approved dependency did not unblock the downstream task")
	}
}
