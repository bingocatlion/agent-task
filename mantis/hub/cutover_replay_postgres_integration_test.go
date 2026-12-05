//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

func TestPostgresCutoverReplaysOriginalCommands(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("MANTIS_CUTOVER_POSTGRES_DSN")
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_cutover" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local staged cutover fixture with verify-full is required")
	}
	raw, err := os.ReadFile(os.Getenv("MANTIS_CUTOVER_REPLAY_FIXTURE"))
	if err != nil {
		t.Fatal("read the temporary staged replay fixture")
	}
	var fixture struct {
		Agent, Reviewer string
		PendingTaskID   string          `json:"pending_task_id"`
		ReviewedTaskID  string          `json:"reviewed_task_id"`
		OriginalReview  json.RawMessage `json:"original_review"`
		OriginalNotes   json.RawMessage `json:"original_notes"`
		RunnerViewPath  string          `json:"runner_view_path"`
		RunnerRequest   json.RawMessage `json:"runner_request"`
		RunnerReceipt   json.RawMessage `json:"original_runner_receipt"`
		RunnerView      json.RawMessage `json:"original_runner_view"`
		DispatchList    json.RawMessage `json:"original_dispatch_list"`
		TaskCommands    []struct {
			Path     string
			Input    json.RawMessage
			Changed  json.RawMessage
			Response json.RawMessage
		} `json:"task_commands"`
		Documents []struct {
			Input    json.RawMessage
			Response json.RawMessage
		} `json:"documents"`
		GraphChecks []struct {
			Path, Role string
			Input      json.RawMessage
			Status     int
			Response   json.RawMessage
		} `json:"graph_checks"`
		PlanChecks struct {
			Owner        string
			HistoryPath  string `json:"history_path"`
			History      json.RawMessage
			ConflictPath string `json:"conflict_path"`
			Conflicts    json.RawMessage
			Published    struct {
				Input, Response json.RawMessage
			}
			CompletedStage struct {
				Ref, Preview json.RawMessage
			} `json:"completed_stage"`
			UnfinishedStage struct {
				Input, Ref, Remaining json.RawMessage
			} `json:"unfinished_stage"`
			InlinePending json.RawMessage `json:"inline_pending"`
		} `json:"plan_checks"`
		WritebackChecks []struct {
			Path                     string
			Input, Changed, Response json.RawMessage
			ReceiptPath              string `json:"receipt_path"`
			Record                   json.RawMessage
			PendingPath              string `json:"pending_path"`
			Pending                  json.RawMessage
		} `json:"writeback_checks"`
		RestoredChecklist string `json:"restored_checklist"`
		RuleChecks        []struct {
			Method, Path, Role string
			Input, Expected    json.RawMessage
			Status             int
		} `json:"rule_checks"`
		LegacyIdentity []RuleVersionReference `json:"legacy_identity"`
		LegacySlug     string                 `json:"legacy_slug"`
		RuleReplay     struct {
			Release, Sync   json.RawMessage
			ReleaseResponse json.RawMessage `json:"release_response"`
			SyncResponse    json.RawMessage `json:"sync_response"`
			NextDraft       json.RawMessage `json:"next_draft"`
		} `json:"rule_replay"`
		MemoryChecks []struct {
			Path, Role string
			Input      json.RawMessage
			Status     int
			Response   json.RawMessage
		} `json:"memory_checks"`
		MemoryReceipts []struct {
			Path, Role               string
			Input, Changed, Response json.RawMessage
		} `json:"memory_receipts"`
		MemoryResolution struct {
			Review, File json.RawMessage
			Content      string
		} `json:"memory_resolution"`
		EnrollmentChecks struct {
			InboxPath string `json:"inbox_path"`
			Inbox     json.RawMessage
			Pending   struct {
				Input json.RawMessage
				Claim ClaimRegistrationInput
			}
			Rejected, Claimed  json.RawMessage
			FreshApproval      json.RawMessage `json:"fresh_approval"`
			FreshDirect        json.RawMessage `json:"fresh_direct"`
			SpentDirect        json.RawMessage `json:"spent_direct"`
			Registered, Direct IssuedAgent
		} `json:"enrollment_checks"`
		LeaseRecoveries struct {
			Old, Consumed      ResumeTaskInput
			OldGeneration      int64 `json:"old_generation"`
			SubmissionRevision int   `json:"submission_revision"`
		} `json:"lease_recoveries"`
		OldClaim   ClaimTaskInput `json:"old_claim"`
		EmptyClaim ClaimInput     `json:"empty_claim"`
		Handoffs   []struct {
			Input    HandoffInput
			Response json.RawMessage
		} `json:"handoffs"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal("decode the temporary staged replay fixture")
	}
	directory := filepath.Dir(os.Getenv("MANTIS_CUTOVER_REPLAY_FIXTURE"))
	schema, err := pg.Open(ctx, dsn, pg.Options{ContentKeyFile: filepath.Join(directory, "cutover-target-content-keys.json"),
		GraphBlobDir: filepath.Join(directory, "cutover-graphs")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = schema.Close() })
	stage, err := schema.CutoverTarget(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var runtime *PostgresRuntime
	if stage.Phase == "active" {
		runtime, err = NewPostgresRuntime(ctx, schema, "cutover-proof", fixture.PlanChecks.Owner, "")
		if err != nil {
			t.Fatal(err)
		}
	} else {
		// A legacy frozen SQLite image may still be staged and read.
		runtime = &PostgresRuntime{schema: schema, features: schema, tenant: "cutover-proof"}
	}
	var runnerInput DispatchInput
	if err := json.Unmarshal(fixture.RunnerRequest, &runnerInput); err != nil {
		t.Fatal("decode the original Runner request")
	}
	server := httptest.NewServer(runtime.ManagedRunnerHandler(runnerInput.BaseURL,
		func(context.Context, storage.RunnerDispatchRef, bool) (Dispatch, error) {
			t.Error("terminal Runner replay entered upstream processing")
			return Dispatch{}, errors.New("terminal Runner replay must reuse its stored receipt")
		}, nil))
	t.Cleanup(server.Close)
	request := func(t *testing.T, method, path, bearer string, body io.Reader, expected int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+APIPrefix+path, body)
		if err != nil {
			t.Fatal(err)
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != expected {
			t.Fatalf("%s %s returned HTTP %d, expected %d", method, path, res.StatusCode, expected)
		}
		result, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	var pending struct {
		Notes    json.RawMessage
		Snapshot Snapshot
	}
	raw = request(t, http.MethodGet, "/projects/demo/tasks/"+fixture.PendingTaskID, fixture.Agent, nil, http.StatusOK)
	if err := json.Unmarshal(raw, &pending); err != nil || pending.Snapshot.NextStep != "Inspect evidence" {
		t.Fatal("the original Agent could not read the current imported checkpoint")
	}
	equalCutoverJSON(t, pending.Notes, fixture.OriginalNotes)

	review := fmt.Sprintf(`{"project":"demo","task_id":%q,"verdict":"approve","expected_submission_revision":1,"review_request_id":"approve-writeback"}`, fixture.ReviewedTaskID)
	raw = request(t, http.MethodPost, "/tasks/review", fixture.Reviewer, strings.NewReader(review), http.StatusOK)
	equalCutoverJSON(t, raw, fixture.OriginalReview)
	changed := strings.TrimSuffix(review, "}") + `,"note":"different"}`
	raw = request(t, http.MethodPost, "/tasks/review", fixture.Reviewer, strings.NewReader(changed), http.StatusConflict)
	var denied Fault
	if err := json.Unmarshal(raw, &denied); err != nil || denied.Code != "CONFLICT" {
		t.Fatal("an altered replay must return the review key conflict")
	}

	raw = request(t, http.MethodGet, fixture.RunnerViewPath, fixture.Agent, nil, http.StatusOK)
	equalCutoverJSON(t, raw, fixture.RunnerView)
	raw = request(t, http.MethodGet, "/projects/demo/dispatches", fixture.Agent, nil, http.StatusOK)
	equalCutoverJSON(t, raw, fixture.DispatchList)
	request(t, http.MethodPost, "/dispatches/submit", fixture.Reviewer, strings.NewReader(string(fixture.RunnerRequest)), http.StatusForbidden)
	raw = request(t, http.MethodPost, "/dispatches/submit", fixture.Agent, strings.NewReader(string(fixture.RunnerRequest)), http.StatusOK)
	equalCutoverJSON(t, raw, fixture.RunnerReceipt)
	raw = request(t, http.MethodPost, "/dispatches/submit", fixture.Agent, strings.NewReader(
		`{"project":"demo","request_id":"original-dispatch","resume":true}`), http.StatusOK)
	equalCutoverJSON(t, raw, fixture.RunnerReceipt)
	runnerInput.WorkflowID = "another-workflow"
	modified, err := json.Marshal(runnerInput)
	if err != nil {
		t.Fatal(err)
	}
	request(t, http.MethodPost, "/dispatches/submit", fixture.Agent, strings.NewReader(string(modified)), http.StatusConflict)
	if len(fixture.TaskCommands) != 7 {
		t.Fatal("the replay fixture must include all seven task command endpoints")
	}
	for _, command := range fixture.TaskCommands {
		t.Run(strings.TrimPrefix(command.Path, "/tasks/"), func(t *testing.T) {
			raw := request(t, http.MethodPost, command.Path, fixture.Agent, strings.NewReader(string(command.Input)), http.StatusOK)
			equalCutoverJSON(t, raw, command.Response)
			raw = request(t, http.MethodPost, command.Path, fixture.Agent, strings.NewReader(string(command.Changed)), http.StatusConflict)
			var problem Fault
			if err := json.Unmarshal(raw, &problem); err != nil || problem.Code != "CONFLICT" {
				t.Fatal("an altered task request must return a receipt conflict")
			}
		})
	}
	commandBody := func(t *testing.T, payload any) io.Reader {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return strings.NewReader(string(raw))
	}
	t.Run("sealed_claims", func(t *testing.T) {
		raw := request(t, http.MethodPost, "/tasks/next", fixture.Agent, commandBody(t, fixture.EmptyClaim), http.StatusOK)
		equalCutoverJSON(t, raw, []byte("null"))
		raw = request(t, http.MethodPost, "/tasks/claim", fixture.Agent, commandBody(t, fixture.OldClaim), http.StatusConflict)
		var problem Fault
		if err := json.Unmarshal(raw, &problem); err != nil || problem.Code != "LEASE_LOST" {
			t.Fatal("an imported lease must remain lost")
		}
		changed := fixture.EmptyClaim
		changed.Labels = []string{"different"}
		raw = request(t, http.MethodPost, "/tasks/next", fixture.Agent, commandBody(t, changed), http.StatusConflict)
		if err := json.Unmarshal(raw, &problem); err != nil || problem.Code != "CONFLICT" {
			t.Fatal("an altered imported claim must return a request conflict")
		}
	})
	if len(fixture.Handoffs) != 4 {
		t.Fatal("the replay fixture must include four handoff receipts")
	}
	for _, handoff := range fixture.Handoffs {
		t.Run(handoff.Input.RequestID, func(t *testing.T) {
			raw := request(t, http.MethodPost, "/tasks/handoff", fixture.Agent, commandBody(t, handoff.Input), http.StatusOK)
			equalCutoverJSON(t, raw, handoff.Response)
			changed := handoff.Input
			changed.Note = "mismatched handoff"
			raw = request(t, http.MethodPost, "/tasks/handoff", fixture.Agent, commandBody(t, changed), http.StatusConflict)
			var problem Fault
			if err := json.Unmarshal(raw, &problem); err != nil || problem.Code != "CONFLICT" {
				t.Fatal("an altered imported handoff must return a request conflict")
			}
		})
	}
	t.Run("sealed_documents", func(t *testing.T) {
		if len(fixture.Documents) != 5 {
			t.Fatal("the fixture must include four exact revisions and a latest-version read")
		}
		for _, document := range fixture.Documents {
			raw := request(t, http.MethodPost, "/documents/get", fixture.Agent, strings.NewReader(string(document.Input)), http.StatusOK)
			equalCutoverJSON(t, raw, document.Response)
		}
	})
	t.Run("repository_graphs", func(t *testing.T) {
		if len(fixture.GraphChecks) != 8 {
			t.Fatal("the fixture must include branch inventory, build, ACL and graph queries")
		}
		for _, check := range fixture.GraphChecks {
			bearer := fixture.Agent
			if check.Role == "reviewer" {
				bearer = fixture.Reviewer
			}
			method, body := http.MethodGet, io.Reader(nil)
			if len(check.Input) != 0 {
				method, body = http.MethodPost, strings.NewReader(string(check.Input))
			}
			raw := request(t, method, check.Path, bearer, body, check.Status)
			if check.Status == http.StatusOK {
				equalCutoverJSON(t, raw, check.Response)
			}
		}
	})
	t.Run("repository_graph_and_rules_over_mcp", func(t *testing.T) {
		handler := runtime.Handler()
		endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("Authorization", "Bearer "+fixture.Reviewer)
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(endpoint.Close)
		client := mcp.NewClient(&mcp.Implementation{Name: "mantis-cutover-acceptance", Version: "1"}, nil)
		session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
			Endpoint: endpoint.URL + hubMCPPath, DisableStandaloneSSE: true,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		verify := func(name string, input, expected json.RawMessage) {
			t.Helper()
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: input})
			if err != nil || result.IsError {
				t.Fatalf("MCP tool %s could not read the staged data: %v", name, err)
			}
			body, err := json.Marshal(result.StructuredContent)
			if err != nil {
				t.Fatal(err)
			}
			var response struct{ Data json.RawMessage }
			if err := json.Unmarshal(body, &response); err != nil {
				t.Fatal(err)
			}
			equalCutoverJSON(t, response.Data, expected)
		}
		for _, check := range fixture.GraphChecks {
			if check.Path == "/graphs/query" && check.Role == "reviewer" && check.Status == http.StatusOK {
				verify("query_repo_graph", check.Input, check.Response)
			}
		}
		for _, check := range fixture.RuleChecks {
			if check.Path == "/rules/resolve" && check.Role == "reviewer" && check.Status == http.StatusOK {
				verify("get_rules", check.Input, check.Expected)
			}
		}
		prompt, err := session.GetPrompt(t.Context(), &mcp.GetPromptParams{Name: "hub-start"})
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(prompt)
		if err != nil {
			t.Fatal(err)
		}
		for _, version := range fixture.LegacyIdentity {
			if !strings.Contains(string(body), fmt.Sprintf("%s@%d", version.Slug, version.Version)) {
				t.Fatal("the start prompt omitted an effective legacy rule version")
			}
		}
	})
	t.Run("memory_versions_permissions_and_search", func(t *testing.T) {
		if len(fixture.MemoryChecks) == 0 {
			t.Fatal("the source memory checks are missing")
		}
		for _, check := range fixture.MemoryChecks {
			if check.Role == "owner" {
				continue
			}
			bearer := map[string]string{"agent": fixture.Agent, "reviewer": fixture.Reviewer}[check.Role]
			raw := request(t, http.MethodPost, check.Path, bearer, bytes.NewReader(check.Input), check.Status)
			if check.Status == http.StatusOK {
				t.Run(check.Role+check.Path, func(t *testing.T) { equalCutoverJSON(t, raw, check.Response) })
			}
		}
	})
	t.Run("migrated_rules_permissions_and_rendering", func(t *testing.T) {
		if len(fixture.RuleChecks) < 5 {
			t.Fatal("the fixture must include rule rendering, drafts and workspace status")
		}
		for _, check := range fixture.RuleChecks {
			if check.Role == "owner" {
				continue
			}
			t.Run(check.Role+check.Path, func(t *testing.T) {
				bearer := map[string]string{"agent": fixture.Agent, "reviewer": fixture.Reviewer}[check.Role]
				var body io.Reader
				if len(check.Input) > 0 {
					body = bytes.NewReader(check.Input)
				}
				raw := request(t, check.Method, check.Path, bearer, body, check.Status)
				if check.Status == http.StatusOK {
					equalCutoverJSON(t, raw, check.Expected)
				}
			})
		}
	})
	t.Run("writable_fixture", func(t *testing.T) {
		server.Close()
		writable := runtime
		if stage.Phase != "active" {
			if err := schema.Close(); err != nil {
				t.Fatal(err)
			}
			writable = cloneWritableCutoverFixture(t, endpoint, directory, fixture.PlanChecks.Owner)
		}
		server = httptest.NewServer(writable.Handler())
		t.Cleanup(server.Close)
		check := fixture.PlanChecks
		t.Run("replay_migrated_rule_releases_and_sync", func(t *testing.T) {
			const snapshotPath = "/projects/demo/snapshot"
			before := request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK)
			for _, rule := range fixture.RuleChecks {
				if rule.Role == "owner" {
					var body io.Reader
					if len(rule.Input) > 0 {
						body = bytes.NewReader(rule.Input)
					}
					equalCutoverJSON(t, request(t, rule.Method, rule.Path, check.Owner, body, rule.Status), rule.Expected)
				}
			}
			const releases = "/rule-sets/releases"
			const sync = "/rules/workspaces/sync"
			replay := fixture.RuleReplay
			request(t, http.MethodPost, releases, fixture.Agent, bytes.NewReader(replay.Release), http.StatusForbidden)
			equalCutoverJSON(t, request(t, http.MethodPost, releases, check.Owner, bytes.NewReader(replay.Release), http.StatusOK),
				replay.ReleaseResponse)
			var release RuleSetReleaseInput
			if err := json.Unmarshal(replay.Release, &release); err != nil {
				t.Fatal(err)
			}
			release.Notes = "Changed release notes"
			request(t, http.MethodPost, releases, check.Owner, commandBody(t, release), http.StatusConflict)
			request(t, http.MethodPost, sync, fixture.Reviewer, bytes.NewReader(replay.Sync), http.StatusForbidden)
			equalCutoverJSON(t, request(t, http.MethodPost, sync, fixture.Agent, bytes.NewReader(replay.Sync), http.StatusOK), replay.SyncResponse)
			var report RuleSyncReport
			if err := json.Unmarshal(replay.Sync, &report); err != nil {
				t.Fatal(err)
			}
			revision := int64(1)
			report.ExpectedRevision = &revision
			request(t, http.MethodPost, sync, fixture.Agent, commandBody(t, report), http.StatusConflict)
			equalCutoverJSON(t, request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK), before)
			input := replay.NextDraft
			request(t, http.MethodPut, "/rule-sets/files", fixture.Reviewer, bytes.NewReader(input), http.StatusForbidden)
			raw := request(t, http.MethodPut, "/rule-sets/files", fixture.Agent, bytes.NewReader(input), http.StatusOK)
			var draft RuleFileVersion
			if err := json.Unmarshal(raw, &draft); err != nil || draft.Version != 3 {
				t.Fatal("the delegated Agent could not continue the original draft")
			}
		})
		t.Run("continue_legacy_rules_after_cutover", func(t *testing.T) {
			var identity IdentityReport
			raw := request(t, http.MethodGet, "/whoami", fixture.Agent, nil, http.StatusOK)
			if err := json.Unmarshal(raw, &identity); err != nil || len(identity.RuleVersions) != 2 ||
				!slices.Equal(identity.RuleVersions, fixture.LegacyIdentity) {
				t.Fatal("Agent identity did not retain the effective legacy rule versions")
			}
			input := RuleInput{Slug: fixture.LegacySlug, Body: "Published after cutover"}
			request(t, http.MethodPost, "/rules", fixture.Reviewer, commandBody(t, input), http.StatusForbidden)
			request(t, http.MethodPost, "/rules/bind", fixture.Agent,
				commandBody(t, RuleBinding{Project: "demo", Slug: input.Slug}), http.StatusForbidden)
			versions := make(chan int, 2)
			t.Run("concurrent_publish", func(t *testing.T) {
				for i := range 2 {
					t.Run(fmt.Sprintf("publisher_%d", i), func(t *testing.T) {
						t.Parallel()
						raw := request(t, http.MethodPost, "/rules", check.Owner, commandBody(t, input), http.StatusOK)
						var rule Rule
						if err := json.Unmarshal(raw, &rule); err != nil || rule.Slug != input.Slug || rule.Body != input.Body {
							t.Fatal("the Owner could not publish a legacy rule revision")
						}
						versions <- rule.Version
					})
				}
			})
			close(versions)
			var revisions []int
			for version := range versions {
				revisions = append(revisions, version)
			}
			slices.Sort(revisions)
			if !slices.Equal(revisions, []int{3, 4}) {
				t.Fatal("concurrent legacy publishers did not continue at versions 3 and 4")
			}
			readVersion := func(project string, version int) {
				t.Helper()
				raw := request(t, http.MethodPost, "/rules/resolve", check.Owner, commandBody(t, RuleQuery{Project: project}), http.StatusOK)
				var effective EffectiveRules
				if err := json.Unmarshal(raw, &effective); err != nil || len(effective.Rules) != 1 ||
					effective.Rules[0].Slug != input.Slug || effective.Rules[0].Version != version {
					t.Fatal("the effective legacy rule did not follow its binding for", project)
				}
			}
			readVersion("legacy-pinned", 1)
			readVersion("legacy-following", 4)
			version := 2
			request(t, http.MethodPost, "/rules/bind", check.Owner,
				commandBody(t, RuleBinding{Project: "legacy-pinned", Slug: input.Slug, Version: &version}), http.StatusOK)
			readVersion("legacy-pinned", 2)
		})
		t.Run("legacy_rules_are_tenant_scoped", func(t *testing.T) {
			const peerOwner = "legacy-rules-peer-fixture-owner-only"
			peer, err := NewPostgresRuntime(t.Context(), writable.features, "legacy-peer", peerOwner, "")
			if err != nil {
				t.Fatal(err)
			}
			original := server
			server = httptest.NewServer(peer.Handler())
			defer func() {
				server.Close()
				server = original
			}()
			const project = "legacy-pinned"
			request(t, http.MethodPost, "/projects", peerOwner, commandBody(t, Project{ID: project}), http.StatusOK)
			input := RuleInput{Slug: fixture.LegacySlug, Body: "Peer tenant only"}
			request(t, http.MethodPost, "/rules", peerOwner, commandBody(t, input), http.StatusOK)
			request(t, http.MethodPost, "/rules/bind", peerOwner, commandBody(t, RuleBinding{Project: project, Slug: input.Slug}), http.StatusOK)
			query := RuleQuery{Project: project}
			raw := request(t, http.MethodPost, "/rules/resolve", peerOwner, commandBody(t, query), http.StatusOK)
			var effective EffectiveRules
			if err := json.Unmarshal(raw, &effective); err != nil || len(effective.Rules) != 1 ||
				effective.Rules[0].Version != 1 || effective.Rules[0].Body != input.Body {
				t.Fatal("peer tenant did not receive its own rule and version")
			}
			request(t, http.MethodPost, "/rules/resolve", check.Owner, commandBody(t, query), http.StatusUnauthorized)
		})
		t.Run("replay_migrated_checklist_writeback", func(t *testing.T) {
			if len(fixture.WritebackChecks) != 2 {
				t.Fatal("the fixture must contain both a confirmation and a conflict")
			}
			const snapshotPath = "/projects/demo/snapshot"
			before := request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK)
			for _, receipt := range fixture.WritebackChecks {
				t.Run(receipt.Path, func(t *testing.T) {
					request(t, http.MethodGet, receipt.ReceiptPath, fixture.Reviewer, nil, http.StatusForbidden)
					request(t, http.MethodPost, receipt.Path, fixture.Reviewer, bytes.NewReader(receipt.Input), http.StatusForbidden)
					equalCutoverJSON(t, request(t, http.MethodGet, receipt.ReceiptPath, check.Owner, nil, http.StatusOK), receipt.Record)
					equalCutoverJSON(t, request(t, http.MethodPost, receipt.Path, check.Owner, bytes.NewReader(receipt.Input), http.StatusOK), receipt.Response)
					request(t, http.MethodPost, receipt.Path, check.Owner, bytes.NewReader(receipt.Changed), http.StatusConflict)
					equalCutoverJSON(t, request(t, http.MethodGet, receipt.PendingPath, check.Owner, nil, http.StatusOK), receipt.Pending)
				})
			}
			equalCutoverJSON(t, request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK), before)
		})
		t.Run("resume_migrated_checklist_with_cli", func(t *testing.T) {
			if len(fixture.WritebackChecks) != 2 || fixture.WritebackChecks[0].Path != "/openspec/conflict" {
				t.Fatal("the source conflict receipt is required")
			}
			conflict := fixture.WritebackChecks[0]
			var source SyncInput
			if err := json.Unmarshal(conflict.Input, &source); err != nil || len(source.Tasks) != 1 || source.Tasks[0].Source == nil {
				t.Fatal("the source conflict must include its bound checklist")
			}
			root := t.TempDir()
			for _, args := range [][]string{{"init", "-q"}, {"config", "--local", "remote.origin.url", "https://" + source.Tasks[0].Source.Remote}} {
				if output, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", root}, args...)...).CombinedOutput(); err != nil {
					t.Fatalf("prepare the local checkout: %v %s", err, output)
				}
			}
			file := filepath.Join(root, filepath.FromSlash(source.SourcePath))
			if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte(fixture.RestoredChecklist), 0600); err != nil {
				t.Fatal(err)
			}
			binary := os.Getenv("MANTIS_CUTOVER_HUB_BIN")
			if !filepath.IsAbs(binary) {
				t.Fatal("an absolute path to the Hub CLI is required for writeback")
			}
			cmd := exec.CommandContext(t.Context(), binary, "sync", "-url", server.URL, "-project", source.Project, "-change", source.Change, "-file", file)
			cmd.Env = append(cmd.Environ(), "MANTIS_TOKEN="+check.Owner)
			result, err := cmd.Output()
			if err != nil {
				t.Fatal("the Hub CLI could not resume the migrated writeback:", err)
			}
			equalCutoverJSON(t, result, []byte(`{"written":1,"acknowledged":1}`))
			body, err := os.ReadFile(file)
			expected := strings.Replace(fixture.RestoredChecklist, "- [ ]", "- [x]", 1)
			if err != nil || string(body) != expected {
				t.Fatal("CLI writeback must change only the approved checkbox")
			}
			equalCutoverJSON(t, request(t, http.MethodGet, conflict.PendingPath, check.Owner, nil, http.StatusOK), []byte("[]"))
			equalCutoverJSON(t, request(t, http.MethodGet, conflict.ReceiptPath, check.Owner, nil, http.StatusOK), conflict.Record)
		})
		t.Run("replay_migrated_memory_commands", func(t *testing.T) {
			want := 11
			if os.Getenv("MANTIS_CUTOVER_PREVIOUS_BINARY") != "" {
				want = 5 // The historical source lacks newer memory and retention receipts.
			}
			if len(fixture.MemoryReceipts) != want {
				t.Fatalf("expected %d memory command receipts, got %d", want, len(fixture.MemoryReceipts))
			}
			const snapshotPath = "/projects/demo/snapshot"
			before := request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK)
			for _, receipt := range fixture.MemoryReceipts {
				t.Run(receipt.Path, func(t *testing.T) {
					bearer := check.Owner
					if receipt.Role == "agent" {
						bearer = fixture.Agent
					}
					request(t, http.MethodPost, receipt.Path, fixture.Reviewer, bytes.NewReader(receipt.Input), http.StatusForbidden)
					raw := request(t, http.MethodPost, receipt.Path, bearer, bytes.NewReader(receipt.Input), http.StatusOK)
					equalCutoverJSON(t, raw, receipt.Response)
					if receipt.Path == "/memory/search/rebuild" {
						if len(receipt.Changed) != 0 {
							t.Fatal("rebuild has no changeable parameters within a project")
						}
						return
					}
					request(t, http.MethodPost, receipt.Path, bearer, bytes.NewReader(receipt.Changed), http.StatusConflict)
				})
			}
			equalCutoverJSON(t, request(t, http.MethodGet, snapshotPath, check.Owner, nil, http.StatusOK), before)
		})
		t.Run("resolve_migrated_file_conflict", func(t *testing.T) {
			resolve := fixture.MemoryResolution
			for _, memory := range fixture.MemoryChecks {
				if memory.Role == "owner" {
					raw := request(t, http.MethodPost, memory.Path, check.Owner, bytes.NewReader(memory.Input), memory.Status)
					equalCutoverJSON(t, raw, memory.Response)
				}
			}
			request(t, http.MethodPost, "/memory/files/conflicts/resolve", fixture.Reviewer, bytes.NewReader(resolve.Review), http.StatusForbidden)
			raw := request(t, http.MethodPost, "/memory/files/conflicts/resolve", check.Owner, bytes.NewReader(resolve.Review), http.StatusOK)
			var reviewed MemoryFileSyncResult
			if err := json.Unmarshal(raw, &reviewed); err != nil || reviewed.Head.Version != 3 {
				t.Fatal("the migrated candidate did not produce a new file version")
			}
			raw = request(t, http.MethodPost, "/memory/files/get", check.Owner, bytes.NewReader(resolve.File), http.StatusOK)
			var file Memory
			if err := json.Unmarshal(raw, &file); err != nil || file.Version != 3 || file.Body != resolve.Content {
				t.Fatal("the new revision does not contain the original candidate")
			}
		})
		equalCutoverJSON(t, request(t, http.MethodGet, check.HistoryPath, check.Owner, nil, http.StatusOK), check.History)
		equalCutoverJSON(t, request(t, http.MethodGet, check.ConflictPath, check.Owner, nil, http.StatusOK), check.Conflicts)
		request(t, http.MethodPost, "/openspec/import/apply", fixture.Agent, strings.NewReader(string(check.Published.Input)), http.StatusForbidden)
		equalCutoverJSON(t, request(t, http.MethodPost, "/openspec/import/apply", check.Owner,
			strings.NewReader(string(check.Published.Input)), http.StatusOK), check.Published.Response)
		equalCutoverJSON(t, request(t, http.MethodPost, "/openspec/stages/preview", check.Owner,
			strings.NewReader(string(check.CompletedStage.Ref)), http.StatusOK), check.CompletedStage.Preview)
		equalCutoverJSON(t, request(t, http.MethodPost, "/openspec/import/preview", check.Owner,
			strings.NewReader(string(check.InlinePending)), http.StatusOK), check.CompletedStage.Preview)

		var stageRef PlanStageRef
		if err := json.Unmarshal(check.UnfinishedStage.Ref, &stageRef); err != nil {
			t.Fatal(err)
		}
		raw := request(t, http.MethodPost, "/openspec/stages", check.Owner, strings.NewReader(string(check.UnfinishedStage.Input)), http.StatusOK)
		var stage PlanStage
		if err := json.Unmarshal(raw, &stage); err != nil || stage.StageID != stageRef.StageID {
			t.Fatal("the original incomplete stage ID was not reused")
		}
		request(t, http.MethodPost, "/openspec/stages/files", check.Owner, strings.NewReader(string(check.UnfinishedStage.Remaining)), http.StatusOK)
		raw = request(t, http.MethodPost, "/openspec/stages/preview", check.Owner, strings.NewReader(string(check.UnfinishedStage.Ref)), http.StatusOK)
		var candidate PlanImportPreview
		if err := json.Unmarshal(raw, &candidate); err != nil || candidate.ExpectedPlanVersion != 2 || len(candidate.Files) != 2 ||
			len(candidate.Tasks) != 1 || candidate.Tasks[0].Action != "retain" {
			t.Fatal("the imported stage could not resume using its original file and plan version")
		}
		final := ApplyPlanBundleInput{Project: stageRef.Project, Change: stageRef.Change, ImportID: candidate.ImportID,
			ManifestSHA256: candidate.ManifestSHA256, ExpectedPlanVersion: &candidate.ExpectedPlanVersion}
		raw = request(t, http.MethodPost, "/openspec/import/apply", check.Owner, commandBody(t, final), http.StatusOK)
		var published, previous PlanImportResult
		if json.Unmarshal(raw, &published) != nil || json.Unmarshal(check.Published.Response, &previous) != nil ||
			published.PlanVersion != 3 || len(published.Tasks) != 1 || len(previous.Tasks) != 1 || published.Tasks[0].ID != previous.Tasks[0].ID {
			t.Fatal("the resumed plan did not publish version 3 against the original task")
		}
		t.Run("continue_migrated_registration_and_invitations", func(t *testing.T) {
			moved := fixture.EnrollmentChecks
			const registration = "/agents/registrations"
			const claimPath = registration + "/claim"
			equalCutoverJSON(t, request(t, http.MethodGet, moved.InboxPath, check.Owner, nil, http.StatusOK), moved.Inbox)
			request(t, http.MethodGet, moved.InboxPath, fixture.Reviewer, nil, http.StatusForbidden)
			request(t, http.MethodPost, registration, "", bytes.NewReader(moved.Pending.Input), http.StatusUnauthorized)
			request(t, http.MethodPost, claimPath, "", bytes.NewReader(moved.Rejected), http.StatusConflict)
			request(t, http.MethodPost, claimPath, "", bytes.NewReader(moved.Claimed), http.StatusConflict)
			request(t, http.MethodPost, "/agents/enroll", "", bytes.NewReader(moved.SpentDirect), http.StatusUnauthorized)

			for _, issued := range []IssuedAgent{moved.Registered, moved.Direct} {
				var identity IdentityReport
				raw := request(t, http.MethodGet, "/whoami", issued.Token, nil, http.StatusOK)
				if err := json.Unmarshal(raw, &identity); err != nil || identity.ID != issued.ID {
					t.Fatal("the Agent originally issued in SQLite lost its identity")
				}
			}
			claim := moved.Pending.Claim
			request(t, http.MethodPost, claimPath, "", commandBody(t, claim), http.StatusConflict)
			wrong := claim
			wrong.Proof = strings.Repeat("0", 64)
			request(t, http.MethodPost, claimPath, "", commandBody(t, wrong), http.StatusUnauthorized)
			decision := moved.InboxPath + "/" + claim.ID + "/decision"
			body := map[string]string{"decision": "approve"}
			request(t, http.MethodPost, decision, fixture.Reviewer, commandBody(t, body), http.StatusForbidden)
			request(t, http.MethodPost, decision, check.Owner, commandBody(t, body), http.StatusOK)

			type claimResult struct {
				status int
				agent  IssuedAgent
			}
			results := make(chan claimResult, 2)
			t.Run("concurrent_claim", func(t *testing.T) {
				for i := range 2 {
					t.Run(fmt.Sprintf("claim_%d", i), func(t *testing.T) {
						t.Parallel()
						req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+APIPrefix+claimPath,
							commandBody(t, claim))
						if err != nil {
							t.Fatal(err)
						}
						req.Header.Set("Content-Type", "application/json")
						response, err := server.Client().Do(req)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = response.Body.Close() }()
						result := claimResult{status: response.StatusCode}
						if result.status == http.StatusOK && json.NewDecoder(response.Body).Decode(&result.agent) != nil {
							t.Fatal("could not read the new Agent identity")
						}
						results <- result
					})
				}
			})
			close(results)
			var statuses []int
			for result := range results {
				statuses = append(statuses, result.status)
				if result.status != http.StatusOK {
					continue
				}
				var identity IdentityReport
				raw := request(t, http.MethodGet, "/whoami", result.agent.Token, nil, http.StatusOK)
				if err := json.Unmarshal(raw, &identity); err != nil || identity.ID != claim.ID || identity.Scope != "read" {
					t.Fatal("the migrated registration did not issue the original identity and scope")
				}
			}
			slices.Sort(statuses)
			if !slices.Equal(statuses, []int{http.StatusOK, http.StatusConflict}) {
				t.Fatal("a migrated registration must issue exactly one Agent credential")
			}
			request(t, http.MethodPost, registration, "", bytes.NewReader(moved.FreshApproval), http.StatusOK)
			request(t, http.MethodPost, registration, "", bytes.NewReader(moved.FreshApproval), http.StatusUnauthorized)
			request(t, http.MethodPost, "/agents/enroll", "", bytes.NewReader(moved.FreshDirect), http.StatusOK)
			request(t, http.MethodPost, "/agents/enroll", "", bytes.NewReader(moved.FreshDirect), http.StatusUnauthorized)
		})
		t.Run("old_recovery_credentials_cannot_resume_new_leases", func(t *testing.T) {
			moved := fixture.LeaseRecoveries
			const resumePath = "/tasks/resume"
			mustLose := func(input ResumeTaskInput) {
				t.Helper()
				raw := request(t, http.MethodPost, resumePath, fixture.Agent, commandBody(t, input), http.StatusConflict)
				var fault Fault
				if err := json.Unmarshal(raw, &fault); err != nil || fault.Code != "LEASE_LOST" {
					t.Fatal("old recovery credentials must return LEASE_LOST")
				}
			}
			for _, retired := range []ResumeTaskInput{moved.Old, moved.Consumed} {
				mustLose(retired)
			}
			request(t, http.MethodPost, "/tasks/review", fixture.Reviewer, commandBody(t, ReviewInput{
				Project: moved.Old.Project, TaskID: moved.Old.TaskID, Verdict: "reject", Note: "Review the migrated task again",
				ExpectedRevision: &moved.SubmissionRevision, RequestID: "cutover-rework",
			}), http.StatusOK)
			var next Claim
			raw := request(t, http.MethodPost, "/tasks/claim", fixture.Agent, commandBody(t, ClaimTaskInput{
				Project: moved.Old.Project, TaskID: moved.Old.TaskID, RequestID: "cutover-reclaim",
			}), http.StatusOK)
			if err := json.Unmarshal(raw, &next); err != nil || next.LeaseGeneration <= moved.OldGeneration {
				t.Fatal("the migrated task did not receive a new lease generation")
			}
			mustLose(moved.Old)
			var ticket ResumeCredential
			raw = request(t, http.MethodPost, resumePath+"/prepare", fixture.Agent, commandBody(t, PrepareResumeInput{
				Project: moved.Old.Project, TaskID: moved.Old.TaskID, LeaseGeneration: next.LeaseGeneration,
			}), http.StatusOK)
			if err := json.Unmarshal(raw, &ticket); err != nil || ticket.RecoveryToken == "" {
				t.Fatal("the successor lease did not receive a recovery credential")
			}
			fresh := moved.Old
			fresh.RecoveryToken = ticket.RecoveryToken
			var resumed Claim
			raw = request(t, http.MethodPost, resumePath, fixture.Agent, commandBody(t, fresh), http.StatusOK)
			if err := json.Unmarshal(raw, &resumed); err != nil || resumed.LeaseGeneration != next.LeaseGeneration+1 {
				t.Fatal("the successor could not resume with its new recovery credential")
			}
		})
	})
}

func cloneWritableCutoverFixture(t *testing.T, original *url.URL, directory, owner string) *PostgresRuntime {
	t.Helper()
	ctx := t.Context()
	admin := *original
	admin.Path = "/postgres"
	query := admin.Query()
	query.Del("pool_max_conns")
	admin.RawQuery = query.Encode()
	connection, err := pgx.Connect(ctx, admin.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	const cloneDatabase = "mantis_test_cutover_writable"
	if _, err := connection.Exec(ctx, "CREATE DATABASE "+cloneDatabase+" TEMPLATE mantis_test_cutover"); err != nil {
		t.Fatal(err)
	}
	// Only the isolated writable clone drops staged triggers. The imported
	// source database remains staged for inspection and replay.
	admin.Path = "/" + cloneDatabase
	clone, err := pgx.Connect(ctx, admin.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clone.Close(context.Background()) })
	if _, err := clone.Exec(ctx, `DO $$
		DECLARE relation record;
		BEGIN
		  FOR relation IN SELECT DISTINCT event_object_table AS table_name FROM information_schema.triggers
		    WHERE trigger_schema='mantis' AND trigger_name='mantis_staged_write_fence'
		  LOOP
		    EXECUTE format('DROP TRIGGER mantis_staged_write_fence ON mantis.%I', relation.table_name);
		  END LOOP;
		  DELETE FROM mantis.cutover_target_stage;
		END;
		$$;`); err != nil {
		t.Fatal(err)
	}
	schema, err := pg.Open(ctx, admin.String(), pg.Options{ContentKeyFile: filepath.Join(directory, "cutover-target-content-keys.json")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = schema.Close() })
	runtime, err := NewPostgresRuntime(ctx, schema, "cutover-proof", owner, "")
	if err != nil {
		t.Fatal(err)
	}
	return runtime
}

func equalCutoverJSON(t *testing.T, first, second []byte) {
	t.Helper()
	var a, b any
	if json.Unmarshal(first, &a) != nil || json.Unmarshal(second, &b) != nil || !reflect.DeepEqual(a, b) {
		t.Fatal("the returned archive does not match the original SQLite response")
	}
}
