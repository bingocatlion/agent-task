// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"sort"
	"time"

	"agentflow/internal/domain"
)

// RunExecutionDuration 统计 LOOP 节点真实执行耗时之和：Σ(节点 FinishedAt − StartedAt)。
// 与 RunDuration（Run 创建 → 最后结束的墙钟差）不同，它不含审批、排队、恢复等待，
// 因此执行耗时 ≤ 端到端墙钟。起止时间缺失或倒挂的节点跳过。
// 纯聚合层只读计算，不触碰执行链路；既有的 RunDuration/RunEndedAt 语义保持不变。
// 有事件流算出的 Timing 时以它为准：节点行只保留最近一次尝试，会漏掉重试前的执行。
func RunExecutionDuration(run domain.Run) int64 {
	if run.Timing != nil {
		return run.Timing.ExecutionMs
	}
	var total int64
	for _, node := range run.Nodes {
		if node == nil || node.StartedAt.IsZero() || node.FinishedAt.IsZero() {
			continue
		}
		elapsed := node.FinishedAt.Sub(node.StartedAt).Milliseconds()
		if elapsed <= 0 {
			continue
		}
		total += elapsed
	}
	return total
}

// RunActiveDuration returns the union of node execution intervals. Unlike
// RunExecutionDuration it does not double-count parallel nodes, so it can be
// subtracted from wall-clock duration when estimating time spent waiting.
func RunActiveDuration(run domain.Run, now time.Time) int64 {
	wallStart, wallEnd := run.CreatedAt, RunEndedAt(run, now)
	if wallStart.IsZero() || !wallEnd.After(wallStart) {
		return 0
	}
	type interval struct{ start, end time.Time }
	intervals := make([]interval, 0, len(run.Nodes))
	for _, node := range run.Nodes {
		if node == nil || node.StartedAt.IsZero() || node.FinishedAt.IsZero() || !node.FinishedAt.After(node.StartedAt) {
			continue
		}
		start, end := node.StartedAt, node.FinishedAt
		if start.Before(wallStart) {
			start = wallStart
		}
		if end.After(wallEnd) {
			end = wallEnd
		}
		if end.After(start) {
			intervals = append(intervals, interval{start: start, end: end})
		}
	}
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool { return intervals[i].start.Before(intervals[j].start) })
	current := intervals[0]
	var total time.Duration
	for _, next := range intervals[1:] {
		if !next.start.After(current.end) {
			if next.end.After(current.end) {
				current.end = next.end
			}
			continue
		}
		total += current.end.Sub(current.start)
		current = next
	}
	total += current.end.Sub(current.start)
	return total.Milliseconds()
}

// RunWaitDuration 为等待时长：端到端墙钟 − 节点活跃区间并集，下限 0。
// 节点活跃区间使用并集，避免并行节点被重复扣减。
func RunWaitDuration(run domain.Run, now time.Time) int64 {
	if run.Timing != nil {
		return run.Timing.WaitingMs
	}
	wait := RunDuration(run, now) - RunActiveDuration(run, now)
	if wait < 0 {
		return 0
	}
	return wait
}
