// SPDX-License-Identifier: GPL-3.0-only

package evolution

import (
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestReplayAssertionsUseLatestPersistedEvidence(t *testing.T) {
	run := domain.Run{ID: "replay-1200", Status: "succeeded",
		Artifacts: []domain.Artifact{
			{Name: "result.json", Path: "output/result.json", Attempt: 2, Content: `{"checks":{"ready":true,"count":12,"ratio":1.5,"blank":" "}}`},
			{Name: "result.json", Path: "output/result.json", Attempt: 1, Content: `{"checks":{"ready":false,"count":2}}`},
		},
		Nodes: map[string]*domain.NodeRun{
			"a-plan": {Status: "succeeded", Output: "核验开始"},
			"b-gate": {Status: "succeeded", Output: "核验结束", GateResult: &domain.GateResult{Decision: "pass"}},
		},
	}
	for _, tc := range []struct {
		name    string
		rule    domain.EvoSOPAssertion
		passed  bool
		witness string
	}{
		{"same artifact name uses highest attempt", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONField,
			Path: "result.json", FieldPath: "$.checks.ready", ExpectedValue: "true"}, true, `="true"`},
		{"integer retained", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONField,
			Path: "result.json", FieldPath: "checks.count", AllowedValues: []string{"11", "12"}}, true, `="12"`},
		{"fraction retained", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONField,
			Path: "result.json", FieldPath: "checks.ratio", Regex: `^1\.5$`}, true, `="1.5"`},
		{"fraction outside regex", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONField,
			Path: "result.json", FieldPath: "checks.ratio", Regex: `^[0-9]+$`}, false, "不匹配正则"},
		{"blank required field", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONValid,
			Path: "result.json", RequiredFields: []string{"checks.blank"}}, false, "缺少必填字段 checks.blank"},
		{"required artifact absent", domain.EvoSOPAssertion{Kind: domain.EvoAssertJSONField,
			Path: "absent.json", FieldPath: "checks.ready", ExpectedValue: "true"}, false, "未找到目标内容 absent.json"},
		{"multiline node output", domain.EvoSOPAssertion{Kind: domain.EvoAssertOutputRegex,
			Regex: `(?s)^核验开始.*核验结束$`}, true, "内容校验通过"},
		{"node output mismatch", domain.EvoSOPAssertion{Kind: domain.EvoAssertOutputRegex,
			Regex: `^核验结束$`}, false, "未匹配正则"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.rule.Enabled = true
			tc.rule.SampleRunID = "run-1200"
			rule, err := ValidateSOPAssertion(tc.rule)
			if err != nil {
				t.Fatal(err)
			}
			actual := EvaluateRunAssertionsForSource(run, "run-1200", []domain.EvoSOPAssertion{rule})
			if len(actual.Results) != 1 || actual.AllPassed != tc.passed || !strings.Contains(actual.Results[0].Detail, tc.witness) {
				t.Fatalf("recovered assertion evidence = %+v", actual)
			}
		})
	}
}

func TestSentenceAssertionsPreserveExpectedEvidenceKind(t *testing.T) {
	for _, tc := range []struct {
		request, kind string
		path, expect  string
		keywords      []string
	}{
		{request: "命令退出码为零", kind: domain.EvoAssertCommandExit, expect: "0"},
		{request: "门禁全部通过", kind: domain.EvoAssertGateVerdict, expect: "pass"},
		{request: "必须生成 summary.md", kind: domain.EvoAssertArtifactExists, path: "summary.md"},
		{request: "报告必须包含「风险」和「结论」", kind: domain.EvoAssertOutputRegex, keywords: []string{"风险", "结论"}},
		{request: "必须包含结论", kind: domain.EvoAssertOutputRegex, keywords: []string{"结论"}},
	} {
		t.Run(tc.kind+"/"+tc.request, func(t *testing.T) {
			rules := ParseAssertionFromSentence(tc.request, nil)
			if len(rules) != 1 || rules[0].Kind != tc.kind || rules[0].Path != tc.path || rules[0].ExpectedValue != tc.expect ||
				strings.Join(rules[0].Contains, ",") != strings.Join(tc.keywords, ",") {
				t.Fatalf("parsed rules = %+v", rules)
			}
		})
	}
}
