// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

type MySQLScyllaFamilyReadback struct {
	Kind                      string `json:"kind"`
	Version                   int    `json:"version"`
	MaterializationRowsSHA256 string `json:"materializationRowsSha256"`
	RepositoryRowsSHA256      string `json:"repositoryRowsSha256"`
	Runs                      int    `json:"runs"`
	Dispatches                int    `json:"dispatches"`
	SealedDispatches          int    `json:"sealedDispatches,omitempty"`
	DeletedDispatches         int    `json:"deletedDispatches,omitempty"`
	Artifacts                 int    `json:"artifacts"`
	RunnerTasks               int    `json:"runnerTasks"`
	RunnerEvents              int    `json:"runnerEvents"`
	Lineage                   int    `json:"lineage"`
	UnpublishedAttempts       int    `json:"unpublishedAttempts"`
}

type scyllaFamilyRow executionstorage.MySQLReverseStageRow

func (row scyllaFamilyRow) cell(column string) any {
	index := slices.Index(row.Columns, column)
	if index < 0 {
		return nil
	}
	return row.Values[index]
}

func (row scyllaFamilyRow) text(column string) string {
	value, _ := row.cell(column).(string)
	return value
}

var errMySQLScyllaFamilyReadback = errors.New("MySQL family repository readback differs from verified execution rows")

// ReadMySQLScyllaFamily checks the normal execution repository against the
// physical rows already audited in tx. The audit account cannot start a Worker
// or change the imported rows while these reads are performed.
func ReadMySQLScyllaFamily(ctx context.Context, tx *sql.Tx, applied executionstorage.ScyllaMySQLFamilyMaterializationReceipt,
	rows []executionstorage.MySQLReverseStageRow,
) (MySQLScyllaFamilyReadback, error) {
	var zero MySQLScyllaFamilyReadback
	db, err := mysqlExecutionGorm(tx)
	if err != nil {
		return zero, err
	}
	store := newStore(db.WithContext(ctx))
	proof := MySQLScyllaFamilyReadback{Kind: "scylladb-mysql-family-repository-readback", Version: 1, MaterializationRowsSHA256: applied.RowsSHA256}
	hash := sha256.New()
	digest := json.NewEncoder(hash)
	if err := digest.Encode([]any{proof.Kind, proof.Version, applied}); err != nil {
		return zero, err
	}
	runRows, taskEvents := make(map[string][]scyllaFamilyRow), make(map[string][]scyllaFamilyRow)
	for _, raw := range rows {
		row := scyllaFamilyRow(raw)
		switch row.Table {
		case "run_nodes", "run_events", "run_artifacts":
			runID := row.text("run_id")
			runRows[runID] = append(runRows[runID], row)
		case "runner_task_events":
			id := row.text("task_id")
			taskEvents[id] = append(taskEvents[id], row)
		}
	}
	runs := make(map[string]domain.Run)
	children := make(map[string][]string)
	for _, raw := range rows {
		row := scyllaFamilyRow(raw)
		if row.Table != "runs" {
			continue
		}
		id, parent := row.text("id"), row.text("quota_parent_run_id")
		run, err := store.ReadRunSnapshot(id)
		if err != nil {
			return zero, errors.Join(errMySQLScyllaFamilyReadback, err)
		}
		if run.ID != id || run.WorkflowID != row.text("workflow_id") ||
			run.ExecutionContext.ProjectID != row.text("quota_project_id") || run.ExecutionContext.ParentRunID != parent ||
			run.Status != row.text("status") || !domain.TerminalRunStatus(run.Status) ||
			!run.LeaseUntil.IsZero() || run.OwnerInstanceID != "" {
			return zero, errMySQLScyllaFamilyReadback
		}
		if err := verifyScyllaFamilyRunRows(run, runRows[id]); err != nil {
			return zero, fmt.Errorf("run graph: %w", err)
		}
		if parent != "" {
			children[parent] = append(children[parent], id)
		}
		// Hash the ordinary repository snapshot and retain only what subsequent
		// lineage checks use. Artifact bodies may be non-UTF-8.
		slices.SortFunc(run.Artifacts, func(a, b domain.Artifact) int { return strings.Compare(a.ID, b.ID) })
		for _, artifact := range run.Artifacts {
			content := sha256.Sum256([]byte(artifact.Content))
			if err := digest.Encode([]any{artifact.ID, content}); err != nil {
				return zero, err
			}
		}
		proof.Artifacts += len(run.Artifacts)
		run.Artifacts = nil
		if err := digest.Encode(run); err != nil {
			return zero, err
		}
		run.Events = nil
		runs[id] = run
	}
	for id := range runs {
		observed, err := store.DispatchChildRunIDs(id)
		want := children[id]
		slices.Sort(observed)
		slices.Sort(want)
		if err != nil || !slices.Equal(observed, want) || !errors.Is(store.RequireRunRestartable(id), runstore.ErrRunDispatchClosed) {
			return zero, errors.Join(errMySQLScyllaFamilyReadback, err)
		}
	}
	proof.Runs = len(runs)
	for _, raw := range rows {
		row := scyllaFamilyRow(raw)
		switch row.Table {
		case "run_dispatch_keys":
			run, err := store.RunForDispatch(row.text("project_id"), row.text("dispatch_key"), row.text("fingerprint"))
			switch {
			case row.text("run_id") == "" && errors.Is(err, runstore.ErrRunDispatchSealed):
				proof.SealedDispatches++
			case row.text("run_id") != "" && errors.Is(err, runstore.ErrRunDispatchDeleted):
				proof.DeletedDispatches++
				if err := digest.Encode([]string{"deleted", row.text("project_id"), row.text("dispatch_key"), row.text("run_id")}); err != nil {
					return zero, err
				}
			case err == nil && run.ID != "" && run.ID == row.text("run_id") && run.ExecutionContext.ParentRunID == "":
			default:
				return zero, errors.Join(errMySQLScyllaFamilyReadback, err)
			}
			proof.Dispatches++
			if err := digest.Encode([]string{row.text("project_id"), row.text("dispatch_key"), run.ID}); err != nil {
				return zero, err
			}
		case executionstorage.ScyllaMySQLFamilyReturnLineageTable:
			if err := verifyScyllaFamilyRepositoryLineage(store.RunsRepo, runs, row); err != nil {
				return zero, fmt.Errorf("child lineage: %w", err)
			}
			proof.Lineage++
			if row.cell("sealed") == true {
				proof.UnpublishedAttempts++
			}
			if err := digest.Encode(row.Values); err != nil {
				return zero, err
			}
		case "runner_tasks":
			id := row.text("id")
			if err := verifyScyllaFamilyRunnerTask(store.RunnersRepo, row, taskEvents[id], digest); err != nil {
				return zero, fmt.Errorf("Runner history: %w", err)
			}
			proof.RunnerTasks++
			proof.RunnerEvents += len(taskEvents[id])
		}
	}
	proof.RepositoryRowsSHA256 = hex.EncodeToString(hash.Sum(nil))
	return proof, nil
}

func verifyScyllaFamilyRunRows(run domain.Run, rows []scyllaFamilyRow) error {
	var nodes, events, artifacts int
	for _, row := range rows {
		switch row.Table {
		case "run_nodes":
			node := run.Nodes[row.text("node_id")]
			payload, ok := row.cell("payload").(json.RawMessage)
			var want domain.NodeRun
			if node == nil || !ok || json.Unmarshal(payload, &want) != nil ||
				node.Status != row.text("status") || int64(node.Attempt) != row.cell("attempt") || !reflect.DeepEqual(*node, want) {
				return errMySQLScyllaFamilyReadback
			}
			nodes++
		case "run_events":
			payload, ok := row.cell("payload").(json.RawMessage)
			var want domain.RunEvent
			if !ok || json.Unmarshal(payload, &want) != nil || events >= len(run.Events) || run.Events[events] != want {
				return errMySQLScyllaFamilyReadback
			}
			events++
		case "run_artifacts":
			index := slices.IndexFunc(run.Artifacts, func(artifact domain.Artifact) bool { return artifact.ID == row.text("id") })
			if index < 0 {
				return errMySQLScyllaFamilyReadback
			}
			artifact := run.Artifacts[index]
			content := sha256.Sum256([]byte(artifact.Content))
			if artifact.RunID != run.ID || artifact.NodeID != row.text("node_id") || int64(artifact.Attempt) != row.cell("attempt") ||
				artifact.Size != row.cell("size_bytes") || hex.EncodeToString(content[:]) != row.text("sha256") {
				return errMySQLScyllaFamilyReadback
			}
			artifacts++
		}
	}
	if nodes != len(run.Nodes) || events != len(run.Events) || artifacts != len(run.Artifacts) {
		return errMySQLScyllaFamilyReadback
	}
	return nil
}

func verifyScyllaFamilyRepositoryLineage(store *RunsRepo, runs map[string]domain.Run, row scyllaFamilyRow) error {
	parent, root := runs[row.text("parent_run_id")], runs[row.text("root_run_id")]
	childID, nodeID := row.text("child_run_id"), row.text("node_id")
	child := runs[childID]
	node := parent.Nodes[nodeID]
	if root.ID == "" || root.ExecutionContext.ParentRunID != "" || parent.ExecutionContext.ProjectID != row.text("project_id") ||
		node == nil || row.cell("current_attachment") != (node.ChildRunID == childID) {
		return errMySQLScyllaFamilyReadback
	}
	if row.cell("sealed") == true {
		found, err := store.RunWithNodes(childID)
		if err != nil || found.ID != "" {
			return errors.Join(errMySQLScyllaFamilyReadback, err)
		}
		return nil
	}
	scope := child.ExecutionContext
	if child.ID != childID || child.WorkflowID != row.text("workflow_id") || scope.ParentRunID != parent.ID ||
		scope.ParentNodeID != nodeID || scope.WorkspaceRunID != root.ID || scope.ProjectID != row.text("project_id") {
		return errMySQLScyllaFamilyReadback
	}
	return nil
}

func verifyScyllaFamilyRunnerTask(store *RunnersRepo, row scyllaFamilyRow, want []scyllaFamilyRow, digest *json.Encoder) error {
	id := row.text("id")
	task, found := store.RunnerTask(id)
	payload, valid := row.cell("payload").(json.RawMessage)
	var projected domain.RunnerTask
	if !found || !valid || json.Unmarshal(payload, &projected) != nil ||
		task.ID != id || task.RunID != projected.RunID || task.NodeID != projected.NodeID ||
		task.Status != row.text("status") || task.RunnerID != row.text("runner_id") ||
		task.LeaseOwner != "" || task.LeaseUntil != nil || int64(task.Attempt) != row.cell("attempt") {
		return errMySQLScyllaFamilyReadback
	}
	events := store.RunnerTaskEvents(id)
	if len(events) != len(want) {
		return errMySQLScyllaFamilyReadback
	}
	for i, event := range events {
		row := want[i]
		stamp, _ := row.cell("ts").(time.Time)
		if exact := row.text("ts_exact_utc"); exact != "" {
			var err error
			stamp, err = time.Parse(time.RFC3339Nano, exact)
			if err != nil {
				return errMySQLScyllaFamilyReadback
			}
		}
		if event.Seq != row.cell("seq") || event.Type != row.text("type") || event.Data != row.text("data") || !event.Ts.Equal(stamp) {
			return errMySQLScyllaFamilyReadback
		}
	}
	return digest.Encode([]any{task, events})
}
