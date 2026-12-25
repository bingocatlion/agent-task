// SPDX-License-Identifier: GPL-3.0-only

package insightstore

import (
	"math"
	"net/url"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// NormalizeExecution validates the ingest contract and normalizes timestamps.
func NormalizeExecution(v *domain.InsightExecution, now time.Time) string {
	if v.Type != "workflow_execution" {
		return "type 必须为 workflow_execution"
	}
	for _, value := range []string{v.ID, v.ExternalExecutionID, v.Workflow.ID, v.Workflow.Name} {
		if strings.TrimSpace(value) == "" || len(value) > 256 {
			return "记录 ID、执行 ID、工作流 ID 与名称必填且不超过 256 字节"
		}
	}
	if len(v.ExternalUserID) > 128 {
		return "externalUserId 不能超过 128 字节"
	}
	if v.Status != "succeeded" && v.Status != "failed" && v.Status != "cancelled" {
		return "只接受 succeeded、failed、cancelled 终态执行汇总"
	}
	if v.StartedAt.Year() < 2000 || v.FinishedAt.Before(v.StartedAt) || v.FinishedAt.After(now.Add(5*time.Minute)) {
		return "开始/结束时间无效，结束时间不能早于开始或晚于当前时间 5 分钟"
	}
	v.StartedAt = v.StartedAt.UTC().Truncate(time.Millisecond)
	v.FinishedAt = v.FinishedAt.UTC().Truncate(time.Millisecond)
	if v.ExecutionDurationMs != nil && (*v.ExecutionDurationMs < 0 || *v.ExecutionDurationMs > 315360000000) {
		return "executionDurationMs 超出范围"
	}
	if v.URL != "" {
		u, err := url.Parse(v.URL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || len(v.URL) > 2048 {
			return "url 必须为无凭据的 HTTP(S) 地址"
		}
	}
	if len(v.Usage) == 0 || len(v.Usage) > 64 {
		return "usage 须包含 1–64 项模型用量"
	}
	seen := map[string]bool{}
	for _, u := range v.Usage {
		if strings.TrimSpace(u.Provider) == "" || strings.TrimSpace(u.Model) == "" || len(u.Provider) > 128 || len(u.Model) > 128 {
			return "每项 usage 须提供 provider 和 model（不超过 128 字节）"
		}
		key := u.Provider + "\x00" + u.Model
		if seen[key] {
			return "同一 provider/model 请合并为一项"
		}
		seen[key] = true
		if reason := ValidateUsageAmounts(u); reason != "" {
			return reason
		}
	}
	return ""
}

// ValidateUsageAmounts checks the token counts and cost of one usage
// entry: every count within 0–10^12, cache tokens included in input,
// reasoning tokens included in output, and a cost consistent with its status.
func ValidateUsageAmounts(u domain.InsightUsage) string {
	for _, n := range []int64{u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.ReasoningTokens} {
		if n < 0 || n > 1e12 {
			return "Token 数须在 0–10^12 之间"
		}
	}
	if u.CacheReadTokens+u.CacheWriteTokens > u.InputTokens || u.ReasoningTokens > u.OutputTokens {
		return "缓存 Token 必须包含在输入中，推理 Token 必须包含在输出中"
	}
	switch u.CostStatus {
	case "unknown":
		if u.CostUSD != nil {
			return "未知成本必须为 null"
		}
	case "reported", "estimated":
		if u.CostUSD == nil || math.IsNaN(*u.CostUSD) || math.IsInf(*u.CostUSD, 0) || *u.CostUSD < 0 || *u.CostUSD > 1e9 {
			return "已知成本须为 0–10^9 USD"
		}
	default:
		return "costStatus 必须为 reported、estimated 或 unknown"
	}
	return ""
}
