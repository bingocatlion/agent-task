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

// Older reservations may have reached a platform that ignored dispatch keys.
// Only this namespace can be replayed when the platform has no association.
const keyedDispatchPrefix = "d1_"

// DispatchInput pins the target LoopForge installation, project and workflow for a request.
type DispatchInput struct {
	ClaimInput
	RequestID       string `json:"request_id"`
	BaseURL         string `json:"base_url"`
	WorkflowID      string `json:"workflow_id"`
	PlatformProject string `json:"platform_project"`
	TaskID          string `json:"task_id,omitempty"`
	BindingID       string `json:"binding_id,omitempty"`
	BindingVersion  int    `json:"binding_version,omitempty"`
	Resume          bool   `json:"resume,omitempty"`
}

// Dispatch identifies one task attempt and its associated upstream run.
type Dispatch struct {
	TaskID          string           `json:"task_id"`
	Attempt         int              `json:"attempt"`
	RunID           string           `json:"run_id,omitempty"`
	Status          string           `json:"status"`
	Title           string           `json:"title"`
	Start           bool             `json:"start"`
	Key             string           `json:"dispatch_key,omitempty"`
	Target          *DispatchBinding `json:"target,omitempty"`
	Input           string           `json:"execution_input,omitempty"`
	InputDigest     string           `json:"input_digest,omitempty"`
	CancelRequested bool             `json:"cancel_requested,omitempty"`
	ReleasePending  bool             `json:"release_pending,omitempty"`
	Automatic       bool             `json:"automatic,omitempty"`
}

func (d Dispatch) KeyedCreation() bool { return strings.HasPrefix(d.Key, keyedDispatchPrefix) }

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
	var snapshot string
	err := tx.QueryRowContext(ctx, `SELECT d.task_id,d.attempt,d.run_id,d.status,d.agent_id,d.fingerprint,t.title,
		d.dispatch_key,d.target_snapshot,d.execution_input,d.input_digest,d.cancel_requested,d.release_pending,d.automatic
		FROM dispatches d JOIN tasks t ON t.id=d.task_id WHERE d.project=? AND d.request_id=?`, project, request).
		Scan(&d.TaskID, &d.Attempt, &d.RunID, &d.Status, &d.agent, &d.fingerprint, &d.Title, &d.Key, &snapshot, &d.Input, &d.InputDigest, &d.CancelRequested, &d.ReleasePending, &d.Automatic)
	if err == nil && snapshot != "" {
		err = json.Unmarshal([]byte(snapshot), &d.Target)
	}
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
	return s.reserveDispatch(ctx, actor, in, "d_", nil)
}

// ReserveKeyedDispatch records a dispatch whose platform must support atomic keyed creation.
func (s *Store) ReserveKeyedDispatch(ctx context.Context, actor Actor, in DispatchInput) (*Dispatch, error) {
	return s.reserveDispatch(ctx, actor, in, keyedDispatchPrefix, nil)
}

func (s *Store) reserveDispatch(ctx context.Context, actor Actor, in DispatchInput, keyPrefix string, automaticTarget *DispatchBinding) (*Dispatch, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.RequestID) || !validID(in.WorkflowID) || !validID(in.PlatformProject) ||
		(in.Change != "" && !validID(in.Change)) || (in.TaskID != "" && !validID(in.TaskID)) || in.Resume ||
		(in.BindingID != "" && (!validID(in.BindingID) || in.BindingVersion < 1)) ||
		(in.BindingID == "" && in.BindingVersion != 0) || !dispatchEndpoint(in.BaseURL) {
		return nil, fault("VALIDATION", "A request ID, LoopForge URL, workflow and project are required.")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	fingerprint := hash(string(payload))
	automatic := automaticTarget != nil
	var denied bool
	dispatch, err := inTx(ctx, s.db, func(tx *sql.Tx) (*Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		existing, err := getDispatch(ctx, tx, in.Project, in.RequestID)
		if err == nil {
			if existing.agent != actor.ID || existing.fingerprint != fingerprint || existing.Automatic != automatic {
				return nil, fault("CONFLICT", "This dispatch request is associated with another Agent or target.")
			}
			if existing.KeyedCreation() && !existing.CancelRequested && (existing.Status == "submitting" || existing.Status == "unresolved") {
				if err := requireDispatchLease(ctx, tx, existing, now); err != nil {
					return nil, err
				}
			}
			return &existing.Dispatch, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if automatic {
			allowed, err := automaticDispatchPermitted(ctx, tx, actor, *automaticTarget, now)
			if err != nil || !allowed {
				return nil, err
			}
			var pending bool
			err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM dispatches d WHERE d.project=? AND `+pendingAutomaticDispatch+`)`, in.Project).Scan(&pending)
			if err != nil || pending {
				return nil, err
			}
		}
		target, err := findDispatchBinding(ctx, tx, in)
		if err != nil {
			return nil, err
		}
		if target == nil {
			denied = true
			return nil, event(ctx, tx, in.Project, "", actor.ID, "dispatch_target_denied", "", now)
		}
		if automatic && *target != *automaticTarget {
			return nil, nil
		}
		if in.BindingID != "" && (target.ID != in.BindingID || target.Version != in.BindingVersion) {
			return nil, fault("CONFLICT", "The dispatch binding was updated. Reload it before submitting.")
		}
		claim, err := s.claimTx(ctx, tx, actor, in.ClaimInput, in.TaskID, now)
		if err != nil || claim == nil {
			return nil, err
		}
		result := &Dispatch{TaskID: claim.ID, Attempt: claim.Attempt, Status: "submitting", Title: claim.Title,
			Start: true, Key: randomID(keyPrefix), Target: target, Automatic: automatic}
		result.Input = fmt.Sprintf("Mantis Hub task %s (project %s, attempt %d, dispatch %s)\n\n%s",
			claim.ID, in.Project, claim.Attempt, in.RequestID, claim.Title)
		result.InputDigest = hash(result.Input)
		snapshot, err := json.Marshal(target)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO dispatches
			(project,request_id,fingerprint,task_id,attempt,agent_id,status,dispatch_key,target_snapshot,execution_input,input_digest,automatic)
			VALUES(?,?,?,?,?,?,'submitting',?,?,?,?,?)`, in.Project, in.RequestID, fingerprint, claim.ID, claim.Attempt, actor.ID,
			result.Key, string(snapshot), result.Input, result.InputDigest, automatic); err != nil {
			return nil, err
		}
		return result, nil
	})
	if err == nil && denied {
		return nil, fault("FORBIDDEN", "No enabled binding for the requested execution target.")
	}
	return dispatch, err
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
		keyed := d.KeyedCreation()
		if keyed && d.CancelRequested {
			return d.Dispatch, nil
		}
		if keyed && in.Status == "unresolved" && d.RunID != "" {
			return d.Dispatch, nil
		}
		if d.Status == "submitting" || (keyed && d.Status == "unresolved") {
			if in.Status != "running" && in.Status != "unresolved" {
				return Dispatch{}, fault("CONFLICT", "Link the upstream run before reconciling it.")
			}
		} else {
			if d.RunID != in.RunID {
				return Dispatch{}, fault("CONFLICT", "Run ID does not match this dispatch.")
			}
			if d.Status != "running" {
				if d.Status == in.Status || (keyed && in.Status == "running") {
					return d.Dispatch, nil
				}
				return Dispatch{}, fault("CONFLICT", "This dispatch is already closed.")
			}
		}
		if err := requireDispatchLease(ctx, tx, d, now); err != nil {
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
		} else if keyed && in.Status == "unresolved" {
			if d.Status != "unresolved" {
				if err := event(ctx, tx, in.Project, d.TaskID, actor.ID, "dispatch_unresolved", "doing", now); err != nil {
					return Dispatch{}, err
				}
			}
		} else {
			if err := finishDispatch(ctx, tx, actor, d.Dispatch, in, now); err != nil {
				return Dispatch{}, err
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE dispatches SET status=?,run_id=? WHERE project=? AND request_id=?`,
			in.Status, in.RunID, in.Project, in.RequestID)
		d.Status, d.RunID = in.Status, in.RunID
		return d.Dispatch, err
	})
}

func requireDispatchLease(ctx context.Context, tx *sql.Tx, dispatch storedDispatch, now int64) error {
	var live int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM tasks WHERE id=? AND status='doing'
		AND claimed_by=? AND attempt=? AND lease_until>?`, dispatch.TaskID, dispatch.agent, dispatch.Attempt, now).Scan(&live)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("LEASE_LOST", "This dispatch no longer holds the task lease.")
	}
	return err
}

// finishDispatch writes execution evidence and releases the active task lease.
func finishDispatch(ctx context.Context, tx *sql.Tx, actor Actor, d Dispatch, in DispatchUpdate, now int64) error {
	taskStatus := "blocked"
	if in.Status == "succeeded" {
		taskStatus = "review"
	}
	if err := note(ctx, tx, d.TaskID, actor.ID, "runner_result", dispatchEvidence(in), now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status=?,submitted_by=?,claimed_by=NULL,claim_token=NULL,lease_until=NULL WHERE id=?`,
		taskStatus, actor.ID, d.TaskID); err != nil {
		return err
	}
	return event(ctx, tx, in.Project, d.TaskID, actor.ID, "task_handoff", taskStatus, now)
}

func dispatchEvidence(in DispatchUpdate) string {
	body := "LoopForge submission could not be confirmed. Investigate before starting a new run."
	if in.RunID != "" {
		body = fmt.Sprintf("LoopForge run %s: %s.", in.RunID, in.Status)
	} else if in.Status == "cancelled" {
		body = "Dispatch key was sealed before a platform run was created."
	}
	if result := strings.TrimSpace(sanitizeMemory(in.Result)); result != "" {
		body += "\n\n" + result
	}
	return body
}
