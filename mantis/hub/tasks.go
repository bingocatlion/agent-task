package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const taskColumns = "id,project,change_key,spec_key,title,status,attempt,priority,claimed_by,lease_until,spec_synced,spec_sync_conflict"
const maxAttempts = 5
const dependencySatisfied = `(dep.status='done' OR (p.unblock_on='review' AND dep.status='review'))`

type scanner interface{ Scan(...any) error }

func scanTask(row scanner) (Task, error) {
	var t Task
	var holder sql.NullString
	var lease sql.NullInt64
	var synced, conflict bool
	err := row.Scan(&t.ID, &t.Project, &t.Change, &t.SpecKey, &t.Title, &t.Status, &t.Attempt, &t.Priority, &holder, &lease, &synced, &conflict)
	t.ClaimedBy = holder.String
	if t.Status == "review" || t.Status == "done" {
		t.SubmissionRevision = t.Attempt
	}
	if t.Status == "done" {
		switch {
		case synced:
			t.SpecSyncStatus = "synced"
		case conflict:
			t.SpecSyncStatus = "conflict"
		default:
			t.SpecSyncStatus = "pending"
		}
	}
	if lease.Valid {
		at := time.UnixMilli(lease.Int64).UTC()
		t.LeaseUntil = &at
	}
	return t, err
}

func taskInTx(ctx context.Context, tx *sql.Tx, project, id string) (TaskDetail, error) {
	t, err := scanTask(tx.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE project=? AND id=?", project, id))
	if errors.Is(err, sql.ErrNoRows) {
		return TaskDetail{}, fault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return TaskDetail{}, err
	}
	d := TaskDetail{Task: t, Notes: []Note{}}
	var payload string
	err = tx.QueryRowContext(ctx, "SELECT payload,author FROM snapshots WHERE task_id=?", id).Scan(&payload, &d.SnapshotAuthor)
	if err == nil {
		var snap Snapshot
		if err := json.Unmarshal([]byte(payload), &snap); err != nil {
			return TaskDetail{}, err
		}
		d.Snapshot = &snap
	} else if !errors.Is(err, sql.ErrNoRows) {
		return TaskDetail{}, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT seq,author,kind,body,created FROM task_notes WHERE task_id=? ORDER BY seq`, id)
	if err != nil {
		return TaskDetail{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var n Note
		var created int64
		if err := rows.Scan(&n.ID, &n.Author, &n.Kind, &n.Body, &created); err != nil {
			return TaskDetail{}, err
		}
		n.Created = time.UnixMilli(created).UTC()
		d.Notes = append(d.Notes, n)
		if n.Kind == "review_reject" {
			d.ReviewFeedback = n.Body
		}
	}
	if err := rows.Err(); err != nil {
		return TaskDetail{}, err
	}
	if err := rows.Close(); err != nil {
		return TaskDetail{}, err
	}
	d.Documents, err = listDocuments(ctx, tx, DocumentScope{Project: project, Change: t.Change, TaskID: id}, true)
	if err != nil {
		return TaskDetail{}, err
	}
	dependencies, err := taskDependencies(ctx, tx, project, id)
	d.Dependencies = dependencies[id]
	return d, err
}

func (s *Store) GetTask(ctx context.Context, actor Actor, project, id string) (TaskDetail, error) {
	if err := projectAccess(actor, project); err != nil {
		return TaskDetail{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDetail, error) { return taskInTx(ctx, tx, project, id) })
}

func (s *Store) ListTasks(ctx context.Context, actor Actor, project string) ([]Task, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) ([]Task, error) {
		tasks, err := listProjectTasks(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		dependencies, err := taskDependencies(ctx, tx, project, "")
		if err != nil {
			return nil, err
		}
		for i := range tasks {
			tasks[i].Dependencies = dependencies[tasks[i].ID]
		}
		return tasks, nil
	})
}

func listProjectTasks(ctx context.Context, tx *sql.Tx, project string) ([]Task, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE project=? ORDER BY change_key,position,id", project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := []Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func taskDependencies(ctx context.Context, tx *sql.Tx, project, taskID string) (map[string][]TaskDependency, error) {
	rows, err := tx.QueryContext(ctx, `SELECT t.id,dep.id,dep.change_key,dep.spec_key,dep.title,dep.status,`+dependencySatisfied+`
		FROM tasks t JOIN projects p ON p.id=t.project JOIN task_deps d ON d.task_id=t.id
		JOIN tasks dep ON dep.id=d.prerequisite AND dep.project=t.project
		WHERE t.project=? AND (?='' OR t.id=?) ORDER BY t.id,dep.change_key,dep.position,dep.id`, project, taskID, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	dependencies := make(map[string][]TaskDependency)
	for rows.Next() {
		var task string
		var dep TaskDependency
		if err := rows.Scan(&task, &dep.ID, &dep.Change, &dep.SpecKey, &dep.Title, &dep.Status, &dep.Satisfied); err != nil {
			return nil, err
		}
		dependencies[task] = append(dependencies[task], dep)
	}
	return dependencies, rows.Err()
}

func note(ctx context.Context, tx *sql.Tx, task, author, kind, body string, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created) VALUES(?,?,?,?,?)`, task, author, kind, body, at)
	return err
}

const noPendingKeyedDispatch = `NOT EXISTS (
	SELECT 1 FROM dispatches d WHERE d.task_id=t.id AND d.attempt=t.attempt
	AND d.dispatch_key GLOB '` + keyedDispatchPrefix + `*'
	AND (d.release_pending=1 OR d.status IN ('submitting','running','unresolved'))
)`

// reap selects and releases expired manual leases in the same transaction.
// A platform run may still be active when the dispatching Agent is offline.
func reap(ctx context.Context, tx *sql.Tx, project string, now int64) (int64, error) {
	const expired = `status='doing' AND lease_until<=? AND (?='' OR project=?) AND ` + noPendingKeyedDispatch
	_, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created)
		SELECT id,'system','lease_expired',
		  CASE WHEN attempt>=? THEN 'Lease expired; retry limit reached.' ELSE 'Lease expired; the task is available for recovery.' END,
		  ? FROM tasks t WHERE `+expired,
		maxAttempts, now, now, project, project)
	if err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
		SELECT project,id,'system','lease_expired',CASE WHEN attempt>=? THEN 'blocked' ELSE 'todo' END,?
		FROM tasks t WHERE `+expired, maxAttempts, now, now, project, project)
	if err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE tasks AS t SET status=CASE WHEN attempt>=? THEN 'blocked' ELSE 'todo' END,
		claimed_by=NULL,claim_token=NULL,lease_until=NULL
		WHERE `+expired, maxAttempts, now, project, project)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) Reap(ctx context.Context) (int64, error) {
	return inTx(ctx, s.db, func(tx *sql.Tx) (int64, error) { return reap(ctx, tx, "", s.now().UnixMilli()) })
}

func (s *Store) claimTx(ctx context.Context, tx *sql.Tx, actor Actor, in ClaimInput, taskID string, now int64) (*Claim, error) {
	if _, err := reap(ctx, tx, in.Project, now); err != nil {
		return nil, err
	}
	var id string
	err := tx.QueryRowContext(ctx, `SELECT t.id FROM tasks t JOIN projects p ON p.id=t.project
		WHERE t.project=? AND (?='' OR t.change_key=?) AND (?='' OR t.id=?) AND t.status='todo'
		  AND `+noPendingKeyedDispatch+`
		  AND (t.preferred_agent IS NULL OR t.preferred_agent=? OR t.preferred_until<=? OR NOT EXISTS (
		    SELECT 1 FROM agents a WHERE a.id=t.preferred_agent AND a.revoked IS NULL AND a.expires>?
		  ))
		  AND NOT EXISTS (
		    SELECT 1 FROM task_deps d JOIN tasks dep ON dep.id=d.prerequisite
		    WHERE d.task_id=t.id AND NOT `+dependencySatisfied+`
		  )
		ORDER BY CASE WHEN t.preferred_agent=? AND t.preferred_until>? THEN 0 ELSE 1 END,
		    t.priority DESC,CASE WHEN t.attempt>0 THEN 0 ELSE 1 END,t.position,t.id LIMIT 1`,
		in.Project, in.Change, in.Change, taskID, taskID, actor.ID, now, now, actor.ID, now).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	token := randomID("claim_")
	_, err = tx.ExecContext(ctx, `UPDATE tasks SET status='doing',attempt=attempt+1,
		claimed_by=?,claim_token=?,lease_until=?,preferred_agent=NULL,preferred_until=NULL WHERE id=?`,
		actor.ID, hash(token), now+s.lease.Milliseconds(), id)
	if err != nil {
		return nil, err
	}
	if err := event(ctx, tx, in.Project, id, actor.ID, "task_claimed", "doing", now); err != nil {
		return nil, err
	}
	if err := recordHeartbeat(ctx, tx, actor.ID, now); err != nil {
		return nil, err
	}
	d, err := taskInTx(ctx, tx, in.Project, id)
	if err != nil {
		return nil, err
	}
	return &Claim{TaskDetail: d, Token: token}, nil
}

func (s *Store) ClaimNext(ctx context.Context, actor Actor, in ClaimInput) (*Claim, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (*Claim, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		return s.claimTx(ctx, tx, actor, in, "", now)
	})
}

func (s *Store) requireLease(ctx context.Context, tx *sql.Tx, actor Actor, in LeaseInput, now int64) error {
	if err := requireActive(ctx, tx, actor, now); err != nil {
		return err
	}
	var current int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM tasks WHERE id=? AND project=? AND status='doing'
		AND claimed_by=? AND claim_token=? AND lease_until>?`, in.TaskID, in.Project, actor.ID, hash(in.ClaimToken), now).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("LEASE_LOST", "This Agent no longer holds a valid lease.")
	}
	return err
}

func (s *Store) renew(ctx context.Context, tx *sql.Tx, id string, now int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE tasks SET lease_until=? WHERE id=?", now+s.lease.Milliseconds(), id)
	return err
}

func (s *Store) Heartbeat(ctx context.Context, actor Actor, in LeaseInput) (TaskDetail, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDetail, error) {
		now := s.now().UnixMilli()
		if err := s.requireLease(ctx, tx, actor, in, now); err != nil {
			return TaskDetail{}, err
		}
		if err := s.renew(ctx, tx, in.TaskID, now); err != nil {
			return TaskDetail{}, err
		}
		if err := recordHeartbeat(ctx, tx, actor.ID, now); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func saveSnapshot(ctx context.Context, tx *sql.Tx, id, agent string, snapshot Snapshot, now int64) error {
	if strings.TrimSpace(snapshot.NextStep) == "" {
		return fault("VALIDATION", "Snapshot next_step is required.")
	}
	buf, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	if len(buf) > 64*1024 {
		return fault("VALIDATION", "Snapshot exceeds 64 KiB.")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO snapshots(task_id,author,payload,updated) VALUES(?,?,?,?)
		ON CONFLICT(task_id) DO UPDATE SET author=excluded.author,payload=excluded.payload,updated=excluded.updated`,
		id, agent, string(buf), now)
	return err
}

func (s *Store) SaveSnapshot(ctx context.Context, actor Actor, in SnapshotInput) (TaskDetail, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDetail, error) {
		now := s.now().UnixMilli()
		if err := s.requireLease(ctx, tx, actor, in.LeaseInput, now); err != nil {
			return TaskDetail{}, err
		}
		if err := saveSnapshot(ctx, tx, in.TaskID, actor.ID, in.Snapshot, now); err != nil {
			return TaskDetail{}, err
		}
		if err := s.renew(ctx, tx, in.TaskID, now); err != nil {
			return TaskDetail{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "snapshot_saved", "doing", now); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func validateNote(body string) bool { return strings.TrimSpace(body) != "" && len(body) <= 16*1024 }

func (s *Store) Handoff(ctx context.Context, actor Actor, in HandoffInput) (HandoffResult, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return HandoffResult{}, err
	}
	if !validID(in.RequestID) || !validateNote(in.Note) ||
		(in.ToStatus != "review" && in.ToStatus != "blocked" && in.ToStatus != "todo") {
		return HandoffResult{}, fault("VALIDATION", "Supply a request ID, note and a review, blocked, or todo target.")
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return HandoffResult{}, err
	}
	fingerprint := hash(string(encoded))
	// Commit the handoff first. A second transaction returns or durably records one next claim.
	_, err = inTx(ctx, s.db, func(tx *sql.Tx) (struct{}, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return struct{}{}, err
		}
		var existing string
		err := tx.QueryRowContext(ctx, `SELECT fingerprint FROM handoff_requests WHERE agent=? AND request_id=?`, actor.ID, in.RequestID).Scan(&existing)
		if err == nil {
			if existing != fingerprint {
				return struct{}{}, fault("CONFLICT", "Request ID was used for a different handoff.")
			}
			return struct{}{}, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return struct{}{}, err
		}
		if err := s.requireLease(ctx, tx, actor, in.LeaseInput, now); err != nil {
			return struct{}{}, err
		}
		if in.Snapshot != nil {
			if err := saveSnapshot(ctx, tx, in.TaskID, actor.ID, *in.Snapshot, now); err != nil {
				return struct{}{}, err
			}
		}
		if err := note(ctx, tx, in.TaskID, actor.ID, "handoff", in.Note, now); err != nil {
			return struct{}{}, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE tasks SET status=?,submitted_by=?,claimed_by=NULL,claim_token=NULL,lease_until=NULL WHERE id=?`,
			in.ToStatus, actor.ID, in.TaskID)
		if err != nil {
			return struct{}{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "task_handoff", in.ToStatus, now); err != nil {
			return struct{}{}, err
		}
		task, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return struct{}{}, err
		}
		payload, err := json.Marshal(HandoffResult{Task: task})
		if err != nil {
			return struct{}{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO handoff_requests(agent,request_id,fingerprint,response,wants_next) VALUES(?,?,?,?,?)`,
			actor.ID, in.RequestID, fingerprint, string(payload), in.ClaimNext)
		return struct{}{}, err
	})
	if err != nil {
		return HandoffResult{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (HandoffResult, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return HandoffResult{}, err
		}
		var wantsNext, resolved bool
		var payload string
		err := tx.QueryRowContext(ctx, `SELECT response,wants_next,next_resolved FROM handoff_requests WHERE agent=? AND request_id=?`,
			actor.ID, in.RequestID).Scan(&payload, &wantsNext, &resolved)
		if err != nil {
			return HandoffResult{}, err
		}
		var out HandoffResult
		if err := json.Unmarshal([]byte(payload), &out); err != nil {
			return HandoffResult{}, err
		}
		if !wantsNext || resolved {
			return out, nil
		}
		out.Next, err = s.claimTx(ctx, tx, actor, ClaimInput{Project: in.Project}, "", now)
		if err != nil {
			return HandoffResult{}, err
		}
		buf, err := json.Marshal(out)
		if err != nil {
			return HandoffResult{}, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE handoff_requests SET response=?,next_resolved=1 WHERE agent=? AND request_id=?`, string(buf), actor.ID, in.RequestID)
		return out, err
	})
}

func (s *Store) Review(ctx context.Context, actor Actor, in ReviewInput) (TaskDetail, error) {
	if !actor.Owner {
		return TaskDetail{}, fault("FORBIDDEN", "An independent Owner credential is required to review a task.")
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if (in.Verdict != "approve" && in.Verdict != "reject") || (in.Verdict == "reject" && !validateNote(in.Note)) || len(in.Note) > 16*1024 {
		return TaskDetail{}, fault("VALIDATION", "Use approve or reject. Rejection requires feedback.")
	}
	if in.ExpectedRevision != nil && (*in.ExpectedRevision <= 0 || !validID(in.RequestID)) ||
		in.ExpectedRevision == nil && in.RequestID != "" {
		return TaskDetail{}, fault("VALIDATION", "Supply both a positive submission revision and a valid review request ID.")
	}
	fingerprint := ""
	if in.RequestID != "" {
		payload, err := json.Marshal(in)
		if err != nil {
			return TaskDetail{}, err
		}
		fingerprint = hash(string(payload))
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDetail, error) {
		now := s.now().UnixMilli()
		if in.RequestID != "" {
			receipt, found, err := reviewReceipt(ctx, tx, actor, in, fingerprint)
			if err != nil || found {
				return receipt, err
			}
		}
		task, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return TaskDetail{}, err
		}
		if task.Status != "review" {
			return TaskDetail{}, fault("CONFLICT", "Only tasks awaiting review can be reviewed.")
		}
		if in.ExpectedRevision != nil && task.SubmissionRevision != *in.ExpectedRevision {
			return TaskDetail{}, fault("CONFLICT", "This submission has changed. Refresh the task before reviewing.")
		}
		if in.ExpectedRevision == nil {
			var previousReview bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM task_notes
				WHERE task_id=? AND kind IN ('review_approve','review_reject'))`, in.TaskID).Scan(&previousReview); err != nil {
				return TaskDetail{}, err
			}
			if previousReview {
				return TaskDetail{}, fault("CONFLICT", "A resubmission requires its current submission revision.")
			}
		}
		if in.Verdict == "approve" {
			_, err = tx.ExecContext(ctx, `UPDATE tasks SET status='done',spec_synced=0,spec_sync_conflict=0 WHERE id=?`, in.TaskID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE tasks SET status='todo',preferred_agent=submitted_by,preferred_until=? WHERE id=?`,
				now+s.preference.Milliseconds(), in.TaskID)
		}
		if err != nil {
			return TaskDetail{}, err
		}
		body := in.Note
		if body == "" {
			body = fmt.Sprintf("Owner verdict: %s", in.Verdict)
		}
		if err := note(ctx, tx, in.TaskID, actor.ID, "review_"+in.Verdict, body, now); err != nil {
			return TaskDetail{}, err
		}
		status := "done"
		if in.Verdict == "reject" {
			status = "todo"
			if _, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created)
				SELECT t.id,'system','dependency_reopened',?,? FROM task_deps d JOIN tasks t ON t.id=d.task_id
				WHERE d.prerequisite=? AND t.status IN ('doing','review')`, "Dependency returned for review: "+task.SpecKey, now, task.ID); err != nil {
				return TaskDetail{}, err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
				SELECT t.project,t.id,?,'dependency_reopened',t.status,? FROM task_deps d JOIN tasks t ON t.id=d.task_id
				WHERE d.prerequisite=? AND t.status IN ('doing','review')`, actor.ID, now, task.ID); err != nil {
				return TaskDetail{}, err
			}
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "review_"+in.Verdict, status, now); err != nil {
			return TaskDetail{}, err
		}
		result, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil || in.RequestID == "" {
			return result, err
		}
		response, err := json.Marshal(result)
		if err != nil {
			return TaskDetail{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO review_requests(project,actor,request_id,fingerprint,response)
			VALUES(?,?,?,?,?)`, in.Project, actor.ID, in.RequestID, fingerprint, string(response))
		return result, err
	})
}

// reviewReceipt returns the committed result for a retry of the same approval request.
func reviewReceipt(ctx context.Context, tx *sql.Tx, actor Actor, in ReviewInput, fingerprint string) (TaskDetail, bool, error) {
	var saved, response string
	err := tx.QueryRowContext(ctx, `SELECT fingerprint,response FROM review_requests
		WHERE project=? AND actor=? AND request_id=?`, in.Project, actor.ID, in.RequestID).Scan(&saved, &response)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskDetail{}, false, nil
	}
	if err != nil {
		return TaskDetail{}, false, err
	}
	if saved != fingerprint {
		return TaskDetail{}, true, fault("CONFLICT", "This request ID was used for a different review.")
	}
	var out TaskDetail
	err = json.Unmarshal([]byte(response), &out)
	return out, true, err
}
