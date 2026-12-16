// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

var _ runstore.DispatchRunStateReader = (*RunsRepo)(nil)

// ReadDispatchedRunState reads the initial header, nodes and events at one
// MySQL statement snapshot. Once a Worker or another writer changes the run,
// the caller uses RunState for the full graph and artifacts.
func (r *RunsRepo) ReadDispatchedRunState(ctx context.Context, created domain.Run) (_ domain.Run, found bool) {
	if !r.isMySQL() || created.ID == "" || created.Revision <= 0 || created.OwnerInstanceID != "" || created.Generation != 0 ||
		created.AdmissionState != "held" && created.AdmissionState != "queued" ||
		len(created.Nodes) > mysqlDispatchMaxRunNodes || len(created.Events) > mysqlDispatchMaxRunEvents {
		return domain.Run{}, false
	}
	if observe := runstore.DispatchTimingObserver(ctx); observe != nil {
		started := time.Now()
		defer func() {
			stage := "engine_finalize_mysql_state"
			if !found {
				stage = "engine_finalize_mysql_state_fallback"
			}
			observe(stage, time.Since(started))
		}()
	}
	var state struct {
		Header runRow `gorm:"embedded"`
		Nodes  []byte `gorm:"column:dispatch_nodes"`
		Events []byte `gorm:"column:dispatch_events"`
	}
	err := r.DB.WithContext(ctx).Raw(`
		SELECT r.*,
			(SELECT JSON_OBJECTAGG(n.node_id, n.payload) FROM run_nodes n WHERE n.run_id = r.id) AS dispatch_nodes,
			(SELECT JSON_OBJECTAGG(e.seq, e.payload) FROM run_events e WHERE e.run_id = r.id) AS dispatch_events
		FROM runs r
		WHERE r.id = ? AND r.revision = ? AND r.status = ? AND r.execution_generation = 0
			AND NOT EXISTS (SELECT 1 FROM run_artifacts a WHERE a.run_id = r.id)`,
		created.ID, created.Revision, created.Status).Scan(&state).Error
	if err != nil || state.Header.ID == "" {
		return domain.Run{}, false
	}
	current := runFromRow(state.Header)
	current.Nodes = make(map[string]*domain.NodeRun, len(created.Nodes))
	if len(state.Nodes) != 0 && json.Unmarshal(state.Nodes, &current.Nodes) != nil || len(current.Nodes) != len(created.Nodes) {
		return domain.Run{}, false
	}
	var events map[int64]domain.RunEvent
	if len(state.Events) != 0 && json.Unmarshal(state.Events, &events) != nil || len(events) != len(created.Events) {
		return domain.Run{}, false
	}
	sequences := make([]int64, 0, len(events))
	for sequence := range events {
		sequences = append(sequences, sequence)
	}
	slices.Sort(sequences)
	for _, sequence := range sequences {
		current.Events = append(current.Events, events[sequence])
	}
	return current, true
}
