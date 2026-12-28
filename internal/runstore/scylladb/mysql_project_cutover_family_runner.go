// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

var errCutoverFamilyRunner = errors.New("ScyllaDB family return has Runner history outside its settled script attempt")

type cutoverFamilyRunnerHistory struct {
	rows        []executionstorage.MySQLReverseStageRow
	receipts    int
	receiptsSHA string
}

// The existing catalog shares kind 7 between one cleanup record and events.
func cutoverFamilyRunnerEventTaskID(key string) string {
	task, sequence, ok := strings.Cut(key, "/")
	if !ok || !strings.HasPrefix(task, domain.RunnerFamilyScriptTaskPrefix) ||
		!validMySQLHistorySHA256(strings.TrimPrefix(task, domain.RunnerFamilyScriptTaskPrefix)) {
		return ""
	}
	seq, err := strconv.ParseInt(sequence, 10, 64)
	if err != nil || seq <= 0 || seq >= domain.RunnerEventSequenceLimit || key != familyEventKey(task, seq) {
		return ""
	}
	return task
}

func projectCutoverFamilyRunnerHistory(runs map[string]domain.Run, roots map[string]string,
	rows []ScyllaMySQLReverseNativeRow,
) (cutoverFamilyRunnerHistory, error) {
	var history cutoverFamilyRunnerHistory
	receipts := make(map[string]runFamilyTaskReceipt)
	proofs := make(map[string]string)
	for _, row := range rows {
		if row.number("kind") != runFamilyTaskKind {
			continue
		}
		root, id := row.text("root_id"), row.text("entry_id")
		var deadline int64
		if raw := row.cell("lease_until_ms"); raw != nil {
			if len(raw) != 8 {
				return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
			}
			deadline = row.number("lease_until_ms")
		}
		body := row.cell("payload")
		receipt, err := decodeFamilyTaskRow(body, deadline, root, id)
		if err != nil || proofs[id] != "" {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		run := runs[receipt.Node.RunID]
		node := run.Nodes[receipt.Node.NodeID]
		terminal := terminalTaskStatus(receipt.Status)
		if run.ID == "" || roots[run.ID] != root || node == nil || receipt.Node.Attempt < 1 || receipt.Node.Attempt > node.Attempt ||
			receipt.Project != run.ExecutionContext.ProjectID || receipt.Runner != run.ExecutionContext.ExecutionRunnerID ||
			receipt.Generation > run.Generation || receipt.AppliedRevision > run.Revision ||
			receipt.StartedMS > 0 && (!terminal || receipt.AppliedRevision == 0) {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		task, digest, err := familyScriptSnapshot(run, root, receipt.Runner, receipt.Node)
		if err != nil || task.ID != id || receipt.Digest != digest {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		proofs[id] = artifactDigest(body)
		receipts[id] = receipt
		// Never publish a reservation or an expired unstarted lease as live SQL work.
		if !terminal {
			continue
		}
		task, err = receipt.taskSnapshot(task)
		if err != nil {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		projected, err := repo.ProjectScyllaMySQLTerminalTask(task)
		if err != nil {
			return cutoverFamilyRunnerHistory{}, err
		}
		history.rows = append(history.rows, projected)
	}
	for _, row := range rows {
		if row.number("kind") != runFamilyTaskEventKind || row.text("entry_id") == runFamilyCleanupKey {
			continue
		}
		id := cutoverFamilyRunnerEventTaskID(row.text("entry_id"))
		receipt := receipts[id]
		body := row.cell("payload")
		var event domain.RunnerTaskEvent
		if id == "" || receipt.Root != row.text("root_id") || receipt.StartedMS == 0 || len(body) > (64<<10)*6+1024 ||
			json.Unmarshal(body, &event) != nil || !validFamilyRunnerEvent(event) || row.text("entry_id") != familyEventKey(id, event.Seq) {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		event.Ts = event.Ts.UTC()
		canonical, err := json.Marshal(event)
		if err != nil || !bytes.Equal(body, canonical) {
			return cutoverFamilyRunnerHistory{}, errCutoverFamilyRunner
		}
		projected, err := repo.ProjectScyllaMySQLRunnerEvent(id, event)
		if err != nil {
			return cutoverFamilyRunnerHistory{}, err
		}
		history.rows = append(history.rows, projected)
	}
	ordered := make([][2]string, 0, len(proofs))
	for _, id := range slices.Sorted(maps.Keys(proofs)) {
		ordered = append(ordered, [2]string{id, proofs[id]})
	}
	history.receipts = len(proofs)
	digest, err := hashMySQLScyllaReport(ordered)
	if err != nil {
		return cutoverFamilyRunnerHistory{}, err
	}
	history.receiptsSHA = digest
	return history, nil
}
