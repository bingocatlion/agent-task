// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	RunActionInboxApproval   = "execution_approval"
	RunActionInboxFailure    = "failed_run"
	RunActionInboxPageSize   = 8
	runActionInboxScanSize   = 16
	runActionInboxGraphReads = 4
)

// RunActionInboxSeek positions the scan inside a project Run index. A month
// with no key seeks to the first older bucket.
type RunActionInboxSeek struct {
	Month     int    `json:"month"`
	AtKey     bool   `json:"atKey,omitempty"`
	CreatedNS int64  `json:"createdNs,omitempty"`
	Address   string `json:"address,omitempty"`
	Shard     int    `json:"shard,omitempty"`
}

func (s RunActionInboxSeek) valid() bool {
	if s.Month == 0 {
		return s == (RunActionInboxSeek{})
	}
	if s.Month < 197001 || s.Month > 226204 || s.Month%100 < 1 || s.Month%100 > 12 {
		return false
	}
	if !s.AtKey {
		return s.CreatedNS == 0 && s.Address == "" && s.Shard == 0
	}
	return len(s.Address) <= 191 && utf8.ValidString(s.Address) && s.Shard >= 0 && s.Shard < runIndexProjectShards
}

type RunActionInboxItem = runstore.RunActionInboxItem

type RunActionInboxPage struct {
	Items []RunActionInboxItem
	Next  *RunActionInboxSeek
}

func (r *RunsRepo) ReadRunActionInboxPage(ctx context.Context, projectID, kind string, after RunActionInboxSeek,
	limit int, actor *FixedNativeApprovalActor, approvalAllowed func(domain.Run) bool,
) (RunActionInboxPage, error) {
	page := RunActionInboxPage{Items: make([]RunActionInboxItem, 0)}
	if !validProjectID(projectID) || !after.valid() || limit < 1 || limit > RunActionInboxPageSize ||
		kind != "" && kind != RunActionInboxApproval && kind != RunActionInboxFailure {
		return page, ErrFixedNativeApprovalInvalid
	}
	if !r.runIndexEnabled() {
		return page, errRunIndexUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()

	canApprove := false
	if r.nativeApprovals && kind != RunActionInboxFailure && actor != nil {
		_, err := r.requireFixedNativeApprovalActor(ctx, projectID, *actor)
		if err != nil && !errors.Is(err, ErrFixedNativeApprovalScope) {
			return page, err
		}
		canApprove = err == nil
	}
	if kind == RunActionInboxApproval && !canApprove {
		return page, nil
	}
	candidates, older, err := r.actionInboxIndexCandidates(ctx, projectID, after)
	if err != nil {
		return page, err
	}
	graphReads := 0
	for i, candidate := range candidates {
		run, err := r.readIndexedRun(ctx, candidate, 0, r.readCommandHeader)
		if err != nil {
			return page, err
		}
		relevant := run.ID != "" && (run.Status == "waiting" && canApprove || run.Status == "failed" && kind != RunActionInboxApproval)
		if relevant {
			graphReads++
			item, found, err := r.readRunActionInboxItem(ctx, candidate, canApprove, kind, approvalAllowed)
			if err != nil {
				return page, err
			}
			if found {
				page.Items = append(page.Items, item)
			}
		}
		if len(page.Items) == limit || i+1 == runActionInboxScanSize || graphReads == runActionInboxGraphReads {
			if i+1 < len(candidates) {
				page.Next = &RunActionInboxSeek{Month: candidate.partition.month, AtKey: true, CreatedNS: candidate.created,
					Address: candidate.address, Shard: candidate.partition.shard}
				if !page.Next.valid() {
					return page, catalogFailure(ctx, "execution action inbox index position is invalid")
				}
			} else {
				page.Next = older
			}
			return page, nil
		}
	}
	page.Next = older
	return page, nil
}

// Read only the newest eligible month, seeking across its four project
// shards. Each shard yields at most scan budget + one lookahead key.
func (r *RunsRepo) actionInboxIndexCandidates(ctx context.Context, projectID string, after RunActionInboxSeek) (
	[]runIndexCandidate, *RunActionInboxSeek, error,
) {
	partitions := addRunIndexPartitions(nil, runIndexProjectPrefix+projectID, runIndexProjectShards)
	month := 0
	for _, partition := range partitions {
		query := "SELECT month FROM " + r.indexBuckets + " WHERE scope=? AND shard=?"
		args := []any{partition.scope, partition.shard}
		if after.Month > 0 {
			if after.AtKey {
				query += " AND month<=?"
			} else {
				query += " AND month<?"
			}
			args = append(args, after.Month)
		}
		err := r.query(ctx, query+" ORDER BY month DESC LIMIT 1", args...).Consistency(gocql.LocalQuorum).
			Idempotent(true).Scan(&partition.month)
		if errors.Is(err, gocql.ErrNotFound) {
			continue
		}
		if err != nil || !(RunActionInboxSeek{Month: partition.month}).valid() || partition.month == 0 {
			return nil, nil, catalogFailure(ctx, "could not read execution action inbox bucket")
		}
		month = max(month, partition.month)
	}
	if month == 0 {
		return nil, nil, nil
	}

	var candidates []runIndexCandidate
	for _, partition := range partitions {
		if partition.month != month {
			continue
		}
		part, err := r.actionInboxIndexShard(ctx, *partition, after)
		if err != nil {
			return nil, nil, err
		}
		candidates = append(candidates, part...)
	}
	slices.SortFunc(candidates, func(a, b runIndexCandidate) int {
		if order := cmp.Compare(b.created, a.created); order != 0 {
			return order
		}
		if order := strings.Compare(a.address, b.address); order != 0 {
			return order
		}
		return cmp.Compare(a.partition.shard, b.partition.shard)
	})
	// The older-month continuation can do one empty terminal probe. It
	// bounds work even when this bucket has only stale index candidates.
	return candidates[:min(len(candidates), runActionInboxScanSize+1)], &RunActionInboxSeek{Month: month}, nil
}

func (r *RunsRepo) actionInboxIndexShard(ctx context.Context, partition runIndexPartition, after RunActionInboxSeek) ([]runIndexCandidate, error) {
	const lookahead = runActionInboxScanSize + 1
	base := "SELECT created_at_ns,command_id FROM " + r.index + " WHERE scope=? AND shard=? AND month=?"
	keys := make([]runIndexCandidate, 0, lookahead)
	read := func(extras string, limit int, args ...any) error {
		values := append([]any{partition.scope, partition.shard, partition.month}, args...)
		values = append(values, limit)
		rows := r.query(ctx, base+extras+" LIMIT ?", values...).Consistency(gocql.LocalQuorum).
			Idempotent(true).PageSize(limit).Iter()
		var key runIndexCandidate
		key.partition = partition
		for rows.Scan(&key.created, &key.address) {
			keys = append(keys, key)
		}
		if err := rows.Close(); err != nil {
			return catalogFailure(ctx, "could not read execution action inbox index")
		}
		return nil
	}
	if partition.month != after.Month || !after.AtKey {
		if err := read("", lookahead); err != nil {
			return nil, err
		}
		return keys, nil
	}
	tieSeek := " AND created_at_ns=? AND command_id>?"
	if partition.shard > after.Shard {
		tieSeek = " AND created_at_ns=? AND command_id>=?"
	}
	if err := read(tieSeek, lookahead, after.CreatedNS, after.Address); err != nil {
		return nil, err
	}
	if left := lookahead - len(keys); left > 0 {
		if err := read(" AND created_at_ns<?", left, after.CreatedNS); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func (r *RunsRepo) readRunActionInboxItem(ctx context.Context, candidate runIndexCandidate, canApprove bool, kind string,
	approvalAllowed func(domain.Run) bool,
) (RunActionInboxItem, bool, error) {
	var command runCommand
	run, err := r.readIndexedRun(ctx, candidate, 0, func(ctx context.Context, address string) (runCommand, error) {
		var err error
		command, err = r.readCommand(ctx, address)
		return command, err
	})
	if err != nil || run.ID == "" || run.IsWorkspace() || run.HistoricalGroup() || run.ExecutionContext.IsEvolutionReplay() {
		return RunActionInboxItem{}, false, err
	}
	item := RunActionInboxItem{
		ProjectID: command.projectID, RunID: run.ID, CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt,
		RunRevision: run.Revision, ExecutionGeneration: run.Generation, AllowedActions: []string{"open"},
	}
	if run.Status == "failed" && kind != RunActionInboxApproval {
		item.Kind = RunActionInboxFailure
		item.Summary = "运行失败，请查看运行详情。"
		if run.FailedBeforeAutoAssignment() {
			item.Summary = "运行未能分配执行机器，请查看运行详情。"
		}
		var failedNode *domain.NodeRun
		// The canonical Scylla Run graph has a storage-enforced 1 MiB cap.
		for id, node := range run.Nodes {
			if node != nil && node.Status == "failed" && (failedNode == nil || node.FinishedAt.After(failedNode.FinishedAt) ||
				node.FinishedAt.Equal(failedNode.FinishedAt) && id < item.NodeID) {
				failedNode, item.NodeID = node, id
			}
		}
		if failedNode != nil {
			item.Expected = runInboxExpectation(failedNode)
			item.Summary = "节点执行失败，请查看节点详情。"
		}
		return item, true, nil
	}
	if !canApprove || run.Status != "waiting" || run.PauseRequested || run.CancelRequested ||
		command.nativeApproval == nil || command.mySQLOrigin != nil {
		return RunActionInboxItem{}, false, nil
	}
	id := command.nativeApproval.NodeID
	node := run.Nodes[id]
	if node == nil || !command.pendingNativeApprovalMatches(id, runInboxExpectation(node)) ||
		(approvalAllowed == nil || !approvalAllowed(run)) {
		return RunActionInboxItem{}, false, nil
	}
	item.Kind, item.NodeID, item.Expected = RunActionInboxApproval, id, runInboxExpectation(node)
	item.Summary = "节点等待人工审批。"
	item.AllowedActions = append(item.AllowedActions, "approve")
	return item, true, nil
}

func runInboxExpectation(n *domain.NodeRun) *domain.NodeDecisionExpectation {
	return &domain.NodeDecisionExpectation{Status: n.Status, Attempt: n.Attempt, ReworkCount: n.ReworkCount}
}

var ErrRunActionInboxSeek = errors.New("invalid execution action inbox cursor")

// ValidateRunActionInboxSeek rejects malformed continuation before any query.
func ValidateRunActionInboxSeek(seek RunActionInboxSeek) error {
	if !seek.valid() || seek.Month == 0 {
		return ErrRunActionInboxSeek
	}
	return nil
}
