// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	mysql "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

var (
	errMySQLDispatchBucketChanged = errors.New("runner admission bucket changed during dispatch")
	mysqlCanonicalDispatchID      = regexp.MustCompile(`^[a-z0-9_-]{1,128}$`)
)

// Keep the fast path to snapshots created by ordinary pinned, top-level SOP
// starts. Workspaces, legacy reservation/child paths, and snapshots with
// existing output or other side effects retain the original transaction.
func mysqlDispatchBatchScope(run domain.Run, entry runDispatchRow) (mysqlDispatchScope, int) {
	ec := run.ExecutionContext
	if !mysqlCanonicalDispatchID.MatchString(run.ID) || !mysqlCanonicalDispatchID.MatchString(entry.DispatchKey) || run.Status != "running" || !isTopLevelSOP(run) || strings.TrimSpace(run.WorkflowID) == "" ||
		!ec.ExecutionPinned || ec.ExecutionMode != domain.ExecutionModeRunner || ec.ExecutionPool != "" ||
		ec.WorkspaceRunID != "" || ec.IsEvolutionReplay() || ec.TaskID != "" || ec.IssueID != "" ||
		run.IssueDispatchGeneration != 0 || ec.ProjectID == "" || strings.TrimSpace(ec.ProjectID) != ec.ProjectID ||
		ec.ProjectID != entry.ProjectID || ec.ExecutionRunnerID == "" || strings.TrimSpace(ec.ExecutionRunnerID) != ec.ExecutionRunnerID ||
		len(run.Nodes) > mysqlDispatchMaxRunNodes || len(run.Events) > mysqlDispatchMaxRunEvents || len(run.Telemetry)+len(run.Logs)+len(run.Artifacts) != 0 {
		return mysqlDispatchScope{}, 0
	}
	for _, event := range run.Events {
		switch event.Type {
		case "run.started", domain.RunEventSandboxSelected, "evolution.canary":
		default:
			return mysqlDispatchScope{}, 0
		}
	}
	// The queue sums these snapshot sizes before constructing batch SQL.
	size := len(jsonBytes(run))
	if size == 0 || size > mysqlDispatchMaxRunSnapshotBytes {
		return mysqlDispatchScope{}, 0
	}
	return mysqlDispatchScope{project: ec.ProjectID, runner: ec.ExecutionRunnerID}, size
}

func (r *RunsRepo) executeMySQLDispatchGroup(scope mysqlDispatchScope, group []*mysqlDispatchRequest) {
	started := time.Now()
	for _, req := range group {
		if req.timing != nil {
			req.timing.elapsed["sql_batch_wait"] += started.Sub(req.queuedAt)
		}
	}
	var timing *sqlDispatchTiming
	for _, req := range group {
		if req.timing != nil {
			timing = &sqlDispatchTiming{elapsed: make(map[string]time.Duration)}
			break
		}
	}
	runs, fallback, err := r.writeMySQLDispatchGroup(scope, group, timing)
	for i, req := range group {
		if req.timing != nil {
			for stage, elapsed := range timing.elapsed {
				req.timing.elapsed[stage] += elapsed
			}
		}
		switch {
		case err == nil:
			if req.timing != nil && len(group) > 1 {
				req.timing.elapsed["sql_batch_persist"] = timing.elapsed["sql_persist"]
			}
			req.done <- mysqlDispatchOutcome{run: runs[i], created: true}
		case fallback:
			// The transaction body rejected the group and rollback finished.
			// Resolve each receipt and any conflicting run through the same
			// per-request rules used outside the batch.
			run, created, singleErr := r.createSQLDispatch(req.run, req.entry, req.timing)
			req.done <- mysqlDispatchOutcome{run: run, created: created, err: singleErr}
		default:
			req.done <- mysqlDispatchOutcome{err: err}
		}
	}
}

func (r *RunsRepo) writeMySQLDispatchGroup(scope mysqlDispatchScope, group []*mysqlDispatchRequest, timing *sqlDispatchTiming) ([]domain.Run, bool, error) {
	db := r.DB.Session(&gorm.Session{SkipDefaultTransaction: true})
	preparing := timing.start()
	headers := make([]map[string]any, 0, len(group))
	var nodes []map[string]any
	for _, req := range group {
		headers = append(headers, runRowValues(req.run))
		for id, node := range req.run.Nodes {
			if node != nil {
				nodes = append(nodes, runNodeRowValues(req.run.ID, id, node))
			}
		}
	}
	timing.record("sql_batch_prepare_rows", preparing)
	preparing = timing.start()
	info, err := newAdmissionScope(db).runner(scope.runner)
	if err != nil {
		return nil, false, err
	}
	bucket := admissionBucketKey(scope.runner, info.personal)
	timing.record("sql_prepare", preparing)
	timing.record("sql_batch_bucket_lookup", preparing)

	started := timing.start()
	tx := db.Begin(r.admissionTxOptions()...)
	timing.record("sql_begin", started)
	if tx.Error != nil {
		return nil, false, tx.Error
	}
	defer func() { _ = tx.Rollback().Error }()

	runs, err := r.insertMySQLDispatchGroup(tx, scope, bucket, group, headers, nodes, timing)
	started = timing.start()
	if err != nil {
		rollback := tx.Rollback().Error
		timing.record("sql_finish", started)
		// No commit has been issued. Retry only the recognized rejections
		// for which single-request handling can produce a different result.
		fallback := rollback == nil && (errors.Is(err, gorm.ErrDuplicatedKey) ||
			errors.Is(err, errMySQLDispatchBucketChanged) || errors.Is(err, projectstore.ErrProjectArchived) ||
			isMySQLDispatchPacketTooLarge(err))
		return nil, fallback, errors.Join(err, rollback)
	}
	err = tx.Commit().Error
	timing.record("sql_finish", started)
	return runs, false, err
}

func isMySQLDispatchPacketTooLarge(err error) bool {
	var serverErr *mysql.MySQLError
	return errors.Is(err, mysql.ErrPktTooLarge) || (errors.As(err, &serverErr) && serverErr.Number == 1153)
}

func (r *RunsRepo) insertMySQLDispatchGroup(tx *gorm.DB, scope mysqlDispatchScope, bucket string, group []*mysqlDispatchRequest,
	headers, nodes []map[string]any, timing *sqlDispatchTiming,
) ([]domain.Run, error) {
	started := timing.start()
	// Existing buckets need only the row lock. A bucket's first allocation
	// uses the original insert-and-lock protocol. This transaction uses READ
	// COMMITTED, so a missing-row probe does not hold a gap lock.
	var existing runAdmissionLockRow
	err := r.locking(tx.Where("id = ?", bucket)).Take(&existing).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = lockAdmissionGate(r.deps, tx, bucket)
	}
	timing.record("sql_gate", started)
	if err != nil {
		return nil, err
	}

	started = timing.start()
	admission := newAdmissionScope(tx)
	info, err := admission.runner(scope.runner)
	if err != nil {
		return nil, err
	}
	if admissionBucketKey(scope.runner, info.personal) != bucket {
		return nil, errMySQLDispatchBucketChanged
	}
	limit, err := admission.limit(bucket)
	if err != nil {
		return nil, err
	}
	var occupied int
	var queued bool
	if limit > 0 {
		occupied, err = admission.occupied(bucket, "")
		if err != nil {
			return nil, err
		}
		if occupied < limit {
			queued, err = admission.hasQueued(bucket, "")
			if err != nil {
				return nil, err
			}
		}
	}

	timing.record("sql_batch_admission_lookup", started)

	// Lock receipts before the project, as the original writer does. Order
	// overlapping receipt inserts consistently across independent writers.
	// Batch keys use the canonical lowercase ASCII dispatch alphabet. SQL
	// still detects a collision with keys written through older callers.
	entries := make([]runDispatchRow, len(group))
	for i, req := range group {
		entries[i] = req.entry
	}
	slices.SortFunc(entries, func(a, b runDispatchRow) int { return strings.Compare(a.DispatchKey, b.DispatchKey) })
	receiptStarted := timing.start()
	err = tx.Create(&entries).Error
	timing.record("sql_batch_receipt_insert", receiptStarted)
	if err != nil {
		return nil, err
	}
	timing.record("sql_prepare", started)

	started = timing.start()
	err = r.lockProjectForWork(tx, scope.project)
	timing.record("sql_project", started)
	if err != nil {
		return nil, err
	}

	started = timing.start()
	runs := make([]domain.Run, 0, len(group))
	var events []map[string]any
	for index, req := range group {
		run := req.run
		run.ConcurrencyExempt, run.AdmissionState = info.personal, "held"
		if limit > 0 && (queued || occupied >= limit) {
			run.Events = slices.Clone(run.Events)
			queueRunForAdmission(&run, bucket, false)
			queued = true
		} else {
			occupied++
		}
		runs = append(runs, run)
		setRunAdmissionRowValues(headers[index], run)
		for i, event := range run.Events {
			if err := r.notifications.enqueueRunNotifications(tx, run, event, int64(i)); err != nil {
				return nil, err
			}
			events = append(events, runEventRowValues(run.ID, int64(i), event))
		}
	}
	slices.SortFunc(headers, func(a, b map[string]any) int {
		return strings.Compare(a["id"].(string), b["id"].(string))
	})
	for _, rows := range []struct {
		table string
		rows  []map[string]any
	}{{"runs", headers}, {"run_nodes", nodes}, {"run_events", events}} {
		if len(rows.rows) == 0 {
			continue
		}
		writeStarted := timing.start()
		err := tx.Table(rows.table).Create(rows.rows).Error
		timing.record("sql_batch_write_"+rows.table, writeStarted)
		if err != nil {
			return nil, fmt.Errorf("write MySQL dispatch %s: %w", rows.table, err)
		}
	}
	timing.record("sql_persist", started)
	return runs, nil
}
