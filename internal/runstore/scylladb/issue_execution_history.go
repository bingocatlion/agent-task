// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	issueExecutionHistoryKind = 2
	issueExecutionPendingKind = 3
	issueExecutionTaskKind    = 4
	issueExecutionProofLimit  = 8
)

// The same Issue partition owns the immutable association, its pending work,
// and the compare-and-set revision that changes Issue status or scope.
type issueExecutionLink struct {
	IssueID     string `json:"issueId"`
	ProjectID   string `json:"projectId"`
	RunID       string `json:"runId"`
	TaskID      string `json:"taskId,omitempty"`
	DispatchKey string `json:"dispatchKey"`
	Fingerprint string `json:"fingerprint"`
}

func issueExecutionLinkFor(command runCommand) issueExecutionLink {
	return issueExecutionLink{IssueID: command.run.ExecutionContext.IssueID, ProjectID: command.projectID,
		RunID: command.run.ID, TaskID: command.run.ExecutionContext.TaskID, DispatchKey: command.key, Fingerprint: command.fingerprint}
}

func (link issueExecutionLink) valid() bool {
	id, err := runIDForCommand(link.ProjectID, link.DispatchKey)
	return err == nil && id == link.RunID && validProjectID(link.IssueID) && validProjectID(link.ProjectID) &&
		(link.TaskID == "" || validProjectID(link.TaskID)) && link.Fingerprint != "" && len(link.Fingerprint) <= 191
}

// This scans original command coordinates once, before the explicit v17
// migration receipt. Paging bounds discovery; LOCAL_SERIAL authenticates the
// original graph, including command tombstones that still retain their graph.
func (db catalogDB) populateIssueExecutionHistory(ctx context.Context) error {
	runs := versionedRunsRepo(db.session, db.keyspace, catalogNativeCheckpointVersion)
	issues := IssuesRepo{session: db.session, authority: qualifiedTable(db.keyspace, issueContentTable)}
	tasks := RunnerTasksRepo{session: db.session, authority: qualifiedTable(db.keyspace, taskAuthorityTable),
		byRun: qualifiedTable(db.keyspace, taskByRunTable)}
	group, scanCtx := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	var issueWriters [32]sync.Mutex
	rows := runs.query(scanCtx, "SELECT command_id FROM "+runs.table).Consistency(gocql.LocalQuorum).PageSize(128).Iter()
	var address string
	for scanCtx.Err() == nil && rows.Scan(&address) {
		id := address
		group.Go(func() error {
			command, err := runs.readCommand(scanCtx, id)
			if err != nil {
				return err
			}
			link := issueExecutionLinkFor(command)
			if link.IssueID == "" && link.TaskID == "" {
				return nil
			}
			if !link.valid() || command.run.IsWorkspace() || command.run.ExecutionContext.ParentRunID != "" {
				return errIssueContentInvalid
			}
			settled, err := issueRunSettled(scanCtx, &tasks, command)
			if err != nil {
				return err
			}
			// Many historical runs can belong to the same Issue. Keep their
			// point reads parallel and serialize only the shared revision update.
			shard := sha256.Sum256([]byte(link.IssueID))[0] % byte(len(issueWriters))
			issueWriters[shard].Lock()
			defer issueWriters[shard].Unlock()
			return issues.recordHistoricalIssueExecution(scanCtx, link, !settled)
		})
	}
	return errors.Join(rows.Close(), group.Wait(), ctx.Err())
}

// Persist the original association before publishing the catalog receipt. A
// future admission path must reserve under this Issue head before it publishes
// a linked Run. Generic Run submission rejects those links after v17.
func (r *IssuesRepo) recordHistoricalIssueExecution(ctx context.Context, link issueExecutionLink, pending bool) error {
	for range issueMutationAttempts {
		row, found, err := r.issueRecord(ctx, link.IssueID, issueExecution)
		if err != nil {
			return err
		}
		if !found || row.project != link.ProjectID || row.revision == math.MaxInt64 || row.executionLinks == math.MaxInt64 {
			return errIssueContentInvalid
		}
		stored, found, err := r.readIssueExecutionLink(ctx, link.IssueID, issueExecutionHistoryKind, link.RunID)
		if err != nil {
			return err
		}
		if found {
			if stored != link {
				return errIssueContentInvalid
			}
			return nil
		}
		applied, err := r.insertIssueExecutionLink(ctx, row, link, pending)
		if err != nil || applied {
			return err
		}
	}
	return issuestore.ErrIssueEditStale
}

func (r *IssuesRepo) readIssueExecutionLink(ctx context.Context, issueID string, kind int, id string) (issueExecutionLink, bool, error) {
	var payload []byte
	query := "SELECT payload FROM " + r.authority + " WHERE issue_id=? AND kind=? AND entry_id=?"
	err := r.query(ctx, query, issueID, kind, id).Consistency(gocql.LocalSerial).Scan(&payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return issueExecutionLink{}, false, nil
	}
	if err != nil {
		return issueExecutionLink{}, false, err
	}
	link, err := decodeIssueExecutionLink(issueID, payload)
	return link, err == nil, err
}

func decodeIssueExecutionLink(issueID string, payload []byte) (issueExecutionLink, error) {
	var link issueExecutionLink
	if len(payload) > 4096 || json.Unmarshal(payload, &link) != nil || link.IssueID != issueID || !link.valid() {
		return issueExecutionLink{}, errIssueContentInvalid
	}
	return link, nil
}

func (r *IssuesRepo) issueExecutionBatch(ctx context.Context) *gocql.Batch {
	batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	return batch
}

func (r *IssuesRepo) insertIssueExecutionLink(ctx context.Context, row scyllaIssueRecord, link issueExecutionLink, pending bool) (bool, error) {
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	payload, err := json.Marshal(link)
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	pendingCount := row.executionPending
	if pending {
		pendingCount++
	}
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=?,execution_links=?,execution_pending=?"+
		" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, row.executionLinks+1, pendingCount, row.id, row.revision, row.project)
	insert := "INSERT INTO " + r.authority + " (issue_id,kind,entry_id,project_id,operation_id,payload) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
	batch.Query(insert, row.id, issueExecutionHistoryKind, link.RunID, row.project, op, payload)
	if pending {
		batch.Query(insert, row.id, issueExecutionPendingKind, link.RunID, row.project, op, payload)
	}
	if link.TaskID != "" {
		batch.Query(insert, row.id, issueExecutionTaskKind, link.TaskID, row.project, op, payload)
	}
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	stored, found, readErr := r.readIssueExecutionLink(proof, row.id, issueExecutionHistoryKind, link.RunID)
	if readErr == nil && found && stored == link {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err)
}

func (r *IssuesRepo) pendingIssueExecution(ctx context.Context, row scyllaIssueRecord) ([]issueExecutionLink, error) {
	if row.executionPending == 0 {
		return nil, nil
	}
	limit := min(row.executionPending, issueExecutionProofLimit)
	query := "SELECT entry_id,payload FROM " + r.authority + " WHERE issue_id=? AND kind=? LIMIT ?"
	rows := r.query(ctx, query, row.id, issueExecutionPendingKind, int(limit)).Consistency(gocql.LocalQuorum).Iter()
	live := make([]issueExecutionLink, 0, limit)
	var id string
	var payload []byte
	for rows.Scan(&id, &payload) {
		link, err := decodeIssueExecutionLink(row.id, payload)
		if err != nil || link.RunID != id || link.ProjectID != row.project {
			return nil, errors.Join(errIssueContentInvalid, rows.Close())
		}
		live = append(live, link)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if int64(len(live)) != limit {
		return nil, issuestore.ErrIssueEditStale
	}
	return live, nil
}

func (r *RunsRepo) verifyIssueExecutionSettled(ctx context.Context, tasks *RunnerTasksRepo, link issueExecutionLink) (bool, error) {
	address, err := commandAddress(link.RunID)
	if err != nil {
		return false, err
	}
	command, err := r.readCommand(ctx, address)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if issueExecutionLinkFor(command) != link || command.run.IsWorkspace() || command.run.ExecutionContext.ParentRunID != "" {
		return false, nil
	}
	return issueRunSettled(ctx, tasks, command)
}

func issueRunSettled(ctx context.Context, tasks *RunnerTasksRepo, command runCommand) (bool, error) {
	run := command.run
	if !domain.TerminalRunStatus(run.Status) || !fixedRunDrained(command) {
		return false, nil
	}
	if command.fixedAdmission != nil {
		if command.fixedAdmission.Settled == nil {
			return false, nil
		}
	} else if run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() || run.WorkspaceHost != "" || run.WorkspaceRoot != "" || run.SandboxID != "" ||
		run.AdmissionState != "" && run.AdmissionState != "unstarted" {
		// An older unleased terminal command can be settled without an admission
		// ticket. Persisted workspace or admission data needs its original proof.
		return false, nil
	}
	busy := false
	err := tasks.walkRunTasks(ctx, command.run.ID, func(row scyllaTaskRow) (bool, error) {
		busy = !row.terminal() || row.leaseExpired
		return busy, nil
	})
	return err == nil && !busy, err
}
