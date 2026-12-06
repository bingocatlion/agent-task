// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub/storage"
)

func TestSQLiteIdentityPresenceReplaysOriginalReceiptWithoutReplacingNewerMetadata(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "presence-receipt"
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Agent"})
	if err != nil {
		t.Fatal(err)
	}
	call := func(ctx context.Context, store *Store, token, input string, status int) string {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/whoami", strings.NewReader(input))
		r.Header.Set("Authorization", "Bearer "+token)
		w := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(w, r)
		if w.Code != status || (status == 0 && w.Body.Len() != 0) {
			t.Fatalf("presence request wanted HTTP %d, got %d: %s", status, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	decodeReceipt := func(raw string) storage.IdentityPresenceReceipt {
		t.Helper()
		var out struct {
			Receipt storage.IdentityPresenceReceipt `json:"presence_receipt"`
		}
		if err := json.Unmarshal([]byte(raw), &out); err != nil || out.Receipt.RequestID == "" {
			t.Fatalf("expected a durable presence receipt: %s (%v)", raw, err)
		}
		return out.Receipt
	}
	const first = `{"machine":"machine-a","model":"model-a","request_id":"first"}`
	const later = `{"machine":"machine-b","model":"model-b","request_id":"later"}`
	// Lose the SQLite commit reply after storing the first report.
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	call(interrupted, fail(cancel), agent.Token, first, 0)
	if interrupted.Err() == nil {
		t.Fatal("the HTTP request was not interrupted after the commit")
	}
	original := decodeReceipt(call(ctx, peer, agent.Token, first, http.StatusOK))
	call(ctx, writer, agent.Token, later, http.StatusOK)
	replay := decodeReceipt(call(ctx, peer, agent.Token, first, http.StatusOK))
	if replay != original {
		t.Fatalf("original presence receipt changed across reports: %+v, %+v", original, replay)
	}
	handler, err := NewHandler(peer, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "presence receipt fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + hubMCPPath,
		HTTPClient: &http.Client{Transport: presenceTestTransport{token: agent.Token}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	toolResult, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "whoami", Arguments: json.RawMessage(first)})
	if err != nil || toolResult.IsError {
		t.Fatalf("could not replay the REST presence receipt over MCP: %v", err)
	}
	toolOutput, err := json.Marshal(toolResult.StructuredContent)
	var toolEnvelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(toolOutput, &toolEnvelope); err != nil || decodeReceipt(string(toolEnvelope.Data)) != original {
		t.Fatalf("MCP did not return the original presence receipt: %v", err)
	}
	if !strings.Contains(call(ctx, peer, agent.Token, strings.Replace(first, "machine-a", "other", 1), http.StatusConflict), "CONFLICT") {
		t.Fatal("identity report did not reject changed input under the original key")
	}
	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER reject_presence_receipt BEFORE INSERT ON command_receipts
		WHEN NEW.kind='identity-presence-report' BEGIN SELECT RAISE(ABORT,'reject fixture receipt'); END;`)
	if err != nil {
		t.Fatal(err)
	}
	call(ctx, writer, agent.Token, `{"machine":"rejected-machine","request_id":"rejected-presence"}`, http.StatusInternalServerError)
	rows, err := peer.Agents(ctx, owner, project)
	if err != nil || len(rows) != 1 || rows[0].Machine != "machine-b" || rows[0].Model != "model-b" {
		t.Fatalf("original report replay overwrote current presence: %+v (%v)", rows, err)
	}
	if err := writer.RevokeAgent(ctx, owner, agent.ID); err != nil {
		t.Fatal(err)
	}
	call(ctx, peer, agent.Token, first, http.StatusUnauthorized)
	t.Log("SQLite presence report replay returned the original receipt while preserving the newer machine and model")
}

type presenceTestTransport struct{ token string }

func (t presenceTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	authorized := request.Clone(request.Context())
	authorized.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(authorized)
}
