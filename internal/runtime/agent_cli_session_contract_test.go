// SPDX-License-Identifier: GPL-3.0-only

package runtime

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAgentCLITranslatorRetainsSessionAndTerminalOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, provider, session, result string
		failed                          bool
		usage                           map[string]int64
		lines, visible                  []string
	}{
		{
			name: "Kimi resume", provider: AgentCLIKimi, session: "kimi-session", result: "Original task verified",
			lines: []string{
				`{"role":"assistant","content":"I will check the task"}`,
				`{"role":"assistant","content":[{"type":"think","thinking":"Check the stored run"},{"type":"text","text":"Original task verified"}],"tool_calls":[{"id":"kimi-call","function":{"name":"mcp__agentflow_session__get_run_snapshot","arguments":"{\"runId\":\"original-run\"}"}}]}`,
				`{"role":"tool","tool_call_id":"kimi-call","content":[{"type":"text","text":"ready"},{"type":"text","text":"settled"}]}`,
				`{"role":"meta","type":"session.resume_hint","session_id":"kimi-session"}`,
			},
			visible: []string{
				`"thinking":"Check the stored run"`,
				`"input":{"runId":"original-run"}`,
				`"tool_use_id":"kimi-call"`,
				`"content":"ready\nsettled"`,
			},
		},
		{
			name: "Cursor rejected tool", provider: AgentCLICursor, session: "cursor-session", result: "Provider busy",
			failed: true,
			usage:  map[string]int64{"input_tokens": 10, "output_tokens": 3, "cache_read_input_tokens": 2},
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"cursor-session","model":"selected-model"}`,
				`{"type":"thinking","subtype":"delta","text":"Read the run first"}`,
				`{"type":"tool_call","subtype":"started","call_id":"cursor-call","tool_call":{"mcpToolCall":{"args":{"serverIdentifier":"agentflow_session","toolName":"get_run_snapshot","args":{"runId":"original-run"}}}}}`,
				`{"type":"tool_call","subtype":"completed","call_id":"cursor-call","tool_call":{"mcpToolCall":{"args":{"serverIdentifier":"agentflow_session","toolName":"get_run_snapshot"},"result":{"rejected":"Project no longer accessible"}}}}`,
				`{"type":"result","is_error":true,"error":{"data":{"name":"Provider busy"}},"usage":{"inputTokens":10,"outputTokens":3,"cacheReadTokens":2}}`,
				`{"type":"result","result":"late success"}`,
			},
			visible: []string{
				`"thinking":"Read the run first"`,
				`"name":"mcp__agentflow_session__get_run_snapshot"`,
				`"content":"Project no longer accessible","is_error":true,"tool_use_id":"cursor-call"`,
			},
		},
		{
			name: "Pi failed terminal", provider: AgentCLIPi, session: "pi-session", result: "Quota exhausted",
			failed: true,
			usage:  map[string]int64{"input_tokens": 8, "output_tokens": 2, "cache_creation_input_tokens": 3, "reasoning_tokens": 4},
			lines: []string{
				`{"type":"session","id":"pi-session"}`,
				`{"type":"turn_start"}`,
				`{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"Inspect the run"}]}}`,
				`{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","contentIndex":0,"delta":"Checking scope"}}`,
				`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"Quota exhausted","usage":{"input":8,"output":2,"cacheWrite":3,"reasoning":4},"content":[{"type":"thinking","thinking":"Checking scope"}]}}`,
				`{"type":"agent_end"}`,
			},
			visible: []string{`"thinking":"Checking scope"`, `"type":"content_block_stop"`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			translate := NewAgentCLITranslator(tc.provider)
			for _, input := range []string{"", "provider notice", "{"} {
				if got := translate(input); len(got) != 0 {
					t.Fatalf("invalid stream frame yielded %v", got)
				}
			}
			var output []string
			for _, input := range tc.lines {
				output = append(output, translate(input)...)
			}
			results := 0
			for _, line := range output {
				var frame struct {
					Type, Result string
					Session      string           `json:"session_id"`
					Failed       bool             `json:"is_error"`
					Usage        map[string]int64 `json:"usage"`
				}
				if err := json.Unmarshal([]byte(line), &frame); err != nil {
					t.Fatal(err)
				}
				if frame.Type != "result" {
					continue
				}
				results++
				if frame.Session != tc.session || frame.Result != tc.result || frame.Failed != tc.failed {
					t.Fatalf("unexpected final frame: %+v", frame)
				}
				for key, want := range tc.usage {
					if got := frame.Usage[key]; got != want {
						t.Errorf("usage %s = %d, want %d", key, got, want)
					}
				}
			}
			if results != 1 {
				t.Fatalf("got %d terminal frames, want one", results)
			}
			joined := strings.Join(output, "\n")
			for _, want := range tc.visible {
				if !strings.Contains(joined, want) {
					t.Errorf("missing protocol evidence %s in %v", want, output)
				}
			}
		})
	}
}
