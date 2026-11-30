package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// MaxDispatchResult limits how much Runner output can be attached to a Hub task.
const MaxDispatchResult = 12000

// DispatchInput pins the target LoopForge installation, project and workflow for a request.
type DispatchInput struct {
	ClaimInput
	RequestID       string `json:"request_id"`
	BaseURL         string `json:"base_url"`
	WorkflowID      string `json:"workflow_id"`
	PlatformProject string `json:"platform_project"`
}

// Dispatch identifies one task attempt and its associated upstream run.
type Dispatch struct {
	TaskID  string `json:"task_id"`
	Attempt int    `json:"attempt"`
	RunID   string `json:"run_id,omitempty"`
	Status  string `json:"status"`
	Title   string `json:"title"`
	Start   bool   `json:"start"`
}

// DispatchUpdate records the upstream run, keeps its lease active or reconciles an outcome.
type DispatchUpdate struct {
	Project   string `json:"project"`
	RequestID string `json:"request_id"`
	RunID     string `json:"run_id,omitempty"`
	Status    string `json:"status"`
	Result    string `json:"result,omitempty"`
}

type storedDispatch struct {
	Dispatch
	agent       string
	fingerprint string
}

// getDispatch loads the immutable reservation and current reconciliation state.
func getDispatch(ctx context.Context, tx *sql.Tx, project, request string) (storedDispatch, error) {
	var d storedDispatch
	err := tx.QueryRowContext(ctx, `SELECT d.task_id,d.attempt,d.run_id,d.status,d.agent_id,d.fingerprint,t.title
		FROM dispatches d JOIN tasks t ON t.id=d.task_id WHERE d.project=? AND d.request_id=?`, project, request).
		Scan(&d.TaskID, &d.Attempt, &d.RunID, &d.Status, &d.agent, &d.fingerprint, &d.Title)
	return d, err
}

// dispatchEndpoint validates the target label before it is used in a request fingerprint.
func dispatchEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(raw) > 512 {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))
}

// ReserveDispatch claims one eligible task and grants exactly one caller permission to submit a run.
func (s *Store) ReserveDispatch(ctx context.Context, actor Actor, in DispatchInput) (*Dispatch, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.RequestID) || !validID(in.WorkflowID) || !validID(in.PlatformProject) ||
		(in.Change != "" && !validID(in.Change)) || !dispatchEndpoint(in.BaseURL) {
		return nil, fault("VALIDATION", "A request ID, LoopForge URL, workflow and project are required.")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	fingerprint := hash(string(payload))
	return inTx(ctx, s.db, func(tx *sql.Tx) (*Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		existing, err := getDispatch(ctx, tx, in.Project, in.RequestID)
		if err == nil {
			if existing.agent != actor.ID || existing.fingerprint != fingerprint {
				return nil, fault("CONFLICT", "This dispatch request is associated with another Agent or target.")
			}
			return &existing.Dispatch, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		claim, err := s.claimTx(ctx, tx, actor, in.ClaimInput, now)
		if err != nil || claim == nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO dispatches(project,request_id,fingerprint,task_id,attempt,agent_id,status)
			VALUES(?,?,?,?,?,?,'submitting')`, in.Project, in.RequestID, fingerprint, claim.ID, claim.Attempt, actor.ID); err != nil {
			return nil, err
		}
		return &Dispatch{TaskID: claim.ID, Attempt: claim.Attempt, Status: "submitting", Title: claim.Title, Start: true}, nil
	})
}

// UpdateDispatch attaches a run, renews its lease, or publishes a terminal result atomically.
func (s *Store) UpdateDispatch(ctx context.Context, actor Actor, in DispatchUpdate) (Dispatch, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return Dispatch{}, err
	}
	if !validID(in.RequestID) || len(in.Result) > MaxDispatchResult ||
		(in.Status != "unresolved" && !validID(in.RunID)) || (in.Status == "unresolved" && in.RunID != "") {
		return Dispatch{}, fault("VALIDATION", "Invalid dispatch update.")
	}
	if in.Status != "running" && in.Status != "succeeded" && in.Status != "failed" && in.Status != "cancelled" && in.Status != "unresolved" {
		return Dispatch{}, fault("VALIDATION", "Unrecognized dispatch status.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return Dispatch{}, err
		}
		d, err := getDispatch(ctx, tx, in.Project, in.RequestID)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && d.agent != actor.ID) {
			return Dispatch{}, fault("NOT_FOUND", "Dispatch not found for this Agent.")
		}
		if err != nil {
			return Dispatch{}, err
		}
		if d.Status == "submitting" {
			if in.Status != "running" && in.Status != "unresolved" {
				return Dispatch{}, fault("CONFLICT", "Link the upstream run before reconciling it.")
			}
		} else {
			if d.RunID != in.RunID {
				return Dispatch{}, fault("CONFLICT", "Run ID does not match this dispatch.")
			}
			if d.Status != "running" {
				if d.Status == in.Status {
					return d.Dispatch, nil
				}
				return Dispatch{}, fault("CONFLICT", "This dispatch is already closed.")
			}
		}
		var live int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM tasks WHERE id=? AND project=? AND status='doing'
			AND claimed_by=? AND attempt=? AND lease_until>?`, d.TaskID, in.Project, actor.ID, d.Attempt, now).Scan(&live)
		if errors.Is(err, sql.ErrNoRows) {
			return Dispatch{}, fault("LEASE_LOST", "This dispatch no longer holds the task lease.")
		}
		if err != nil {
			return Dispatch{}, err
		}
		if in.Status == "running" {
			if err := s.renew(ctx, tx, d.TaskID, now); err != nil {
				return Dispatch{}, err
			}
			if err := recordHeartbeat(ctx, tx, actor.ID, now); err != nil {
				return Dispatch{}, err
			}
			if d.Status == "running" {
				return d.Dispatch, nil
			}
		} else if err := finishDispatch(ctx, tx, actor, d.Dispatch, in, now); err != nil {
			return Dispatch{}, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE dispatches SET status=?,run_id=? WHERE project=? AND request_id=?`,
			in.Status, in.RunID, in.Project, in.RequestID)
		d.Status, d.RunID = in.Status, in.RunID
		return d.Dispatch, err
	})
}

// finishDispatch writes execution evidence and releases the active task lease.
func finishDispatch(ctx context.Context, tx *sql.Tx, actor Actor, d Dispatch, in DispatchUpdate, now int64) error {
	taskStatus := "blocked"
	if in.Status == "succeeded" {
		taskStatus = "review"
	}
	body := "LoopForge submission could not be confirmed. Investigate before starting a new run."
	if in.RunID != "" {
		body = fmt.Sprintf("LoopForge run %s: %s.", in.RunID, in.Status)
	}
	if result := strings.TrimSpace(sanitizeMemory(in.Result)); result != "" {
		body += "\n\n" + result
	}
	if err := note(ctx, tx, d.TaskID, actor.ID, "runner_result", body, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status=?,submitted_by=?,claimed_by=NULL,claim_token=NULL,lease_until=NULL WHERE id=?`,
		taskStatus, actor.ID, d.TaskID); err != nil {
		return err
	}
	return event(ctx, tx, in.Project, d.TaskID, actor.ID, "task_handoff", taskStatus, now)
}
