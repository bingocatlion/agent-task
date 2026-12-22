package runtime

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestOpenCodeStreamRetainsToolTranscriptThroughFinalAnswer(t *testing.T) {
	translate := NewAgentCLITranslator(AgentCLIOpenCode)
	var lines []string
	for _, raw := range []string{
		`{"type":"step_start","sessionID":"ses_notes"}`,
		`{"type":"reasoning","sessionID":"ses_notes","part":{"text":"Check the original notes."}}`,
		`{"type":"tool_use","sessionID":"ses_notes","part":{"callID":"read-first","tool":"notes_read","state":{"status":"error","input":{"path":"missing.txt"},"error":"file not found"}}}`,
		`{"type":"tool_use","sessionID":"ses_notes","part":{"callID":"read-next","tool":"notes_read","state":{"status":"completed","input":{"path":"项目/notes.txt"},"output":{"text":"第一行\n第二行"}}}}`,
		`{"type":"step_finish","sessionID":"ses_notes","part":{"reason":"tool-calls","tokens":{"input":10,"output":3,"reasoning":2,"cache":{"read":8,"write":1}}}}`,
		`{"type":"text","sessionID":"ses_notes","part":{"text":"已读取项目记录。"}}`,
		`{"type":"step_finish","sessionID":"ses_notes","part":{"reason":"stop","tokens":{"input":4,"output":6,"reasoning":1,"cache":{"read":2,"write":3}}}}`,
	} {
		lines = append(lines, translate(raw)...)
	}
	// A tool-only step keeps the turn open; the eventual result carries the
	// final answer and usage from both steps under the same resumable session.
	want := `[
  {"type":"system","subtype":"init","session_id":"ses_notes"},
  {"type":"assistant","session_id":"ses_notes","message":{"role":"assistant","content":[{"type":"thinking","thinking":"Check the original notes."}]}},
  {"type":"assistant","session_id":"ses_notes","message":{"role":"assistant","content":[{"type":"tool_use","id":"read-first","name":"notes_read","input":{"path":"missing.txt"}}]}},
  {"type":"user","session_id":"ses_notes","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"read-first","is_error":true,"content":"file not found"}]}},
  {"type":"assistant","session_id":"ses_notes","message":{"role":"assistant","content":[{"type":"tool_use","id":"read-next","name":"notes_read","input":{"path":"项目/notes.txt"}}]}},
  {"type":"user","session_id":"ses_notes","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"read-next","is_error":false,"content":"{\"text\":\"第一行\\n第二行\"}"}]}},
  {"type":"assistant","session_id":"ses_notes","message":{"role":"assistant","content":[{"type":"text","text":"已读取项目记录。"}]}},
  {"type":"result","subtype":"success","session_id":"ses_notes","result":"已读取项目记录。","is_error":false,"usage":{"input_tokens":14,"output_tokens":9,"reasoning_tokens":3,"cache_read_input_tokens":10,"cache_creation_input_tokens":4}}
]`
	var gotEvents, wantEvents []any
	if err := json.Unmarshal([]byte("["+strings.Join(lines, ",")+"]"), &gotEvents); err != nil {
		t.Fatalf("invalid translated JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &wantEvents); err != nil {
		t.Fatalf("invalid expected transcript: %v", err)
	}
	if !reflect.DeepEqual(gotEvents, wantEvents) {
		t.Fatalf("translated transcript:\n%s\nwant:\n%s", strings.Join(lines, "\n"), want)
	}
}

func TestOpenCodeStreamReportsNestedProviderError(t *testing.T) {
	translate := NewAgentCLITranslator(AgentCLIOpenCode)
	translate(`{"type":"step_start","sessionID":"ses_notes"}`)
	lines := translate(`{"type":"error","sessionID":"ses_notes","error":{"name":"APIError","data":{"message":"The selected model is temporarily unavailable"}}}`)
	if len(lines) != 1 {
		t.Fatalf("provider error produced %d frames: %v", len(lines), lines)
	}
	var result struct {
		Type      string `json:"type"`
		SessionID string `json:"session_id"`
		IsError   bool   `json:"is_error"`
		Message   string `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &result); err != nil {
		t.Fatal(err)
	}
	if result.Type != "result" || result.SessionID != "ses_notes" || !result.IsError || result.Message != "The selected model is temporarily unavailable" {
		t.Fatalf("lost provider diagnostic or session identity: %s", lines[0])
	}
	if lines := translate(`{"type":"step_finish","sessionID":"ses_notes","part":{"reason":"stop"}}`); len(lines) != 0 {
		t.Fatalf("step cleanup emitted another result after provider failure: %v", lines)
	}
}
