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

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// MaxDispatchResult limits how much Runner output can be attached to a Hub task.
const MaxDispatchResult = 12000

// Older reservations may have reached a platform that ignored dispatch keys.
// Only this namespace can be replayed when the platform has no association.
const keyedDispatchPrefix = storage.KeyedDispatchPrefix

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

type Dispatch = storage.Dispatch

// DispatchUpdate records the upstream run, keeps its lease active or reconciles an outcome.
type DispatchUpdate struct {
	Project   string `json:"project"`
	RequestID string `json:"request_id"`
	RunID     string `json:"run_id,omitempty"`
	Status    string `json:"status"`
	Result    string `json:"result,omitempty"`
}

type storedDispatch struct {
	sqlite.RunnerDispatchRecord
}

// getDispatch loads the immutable reservation and current reconciliation state.
func getDispatch(ctx context.Context, tx *sql.Tx, project, request string) (storedDispatch, error) {
	row, err := sqlite.ReadRunnerDispatch(ctx, tx, project, request)
	return storedDispatch{row}, err
}

func (d storedDispatch) acceptsCredential(actor Actor) bool {
	return d.ReturnTenant == "" || (d.CredentialHash.Valid && d.CredentialHash.String == actor.credentialHash)
}

func (d storedDispatch) requestMatches(in DispatchInput, sqliteFingerprint string) (bool, error) {
	if d.ReturnTenant == "" {
		return d.Fingerprint == sqliteFingerprint, nil
	}
	fingerprint, err := storage.RunnerReservationFingerprint(runnerReservation(storage.ProjectKey{Tenant: d.ReturnTenant, Project: in.Project}, in))
	return d.Fingerprint == fingerprint, err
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
	return s.reserveDispatch(ctx, actor, in, "d_", nil, 0)
}

// ReserveKeyedDispatch records a dispatch whose platform must support atomic keyed creation.
func (s *Store) ReserveKeyedDispatch(ctx context.Context, actor Actor, in DispatchInput) (*Dispatch, error) {
	return s.reserveDispatch(ctx, actor, in, keyedDispatchPrefix, nil, 0)
}

func (s *Store) reserveDispatch(ctx context.Context, actor Actor, in DispatchInput, keyPrefix string, automaticTarget *DispatchBinding, policyVersion int64) (*Dispatch, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if err := validateDispatchReservation(in); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	fingerprint := hash(string(payload))
	automatic := automaticTarget != nil
	var emptyReceipt storage.RunnerEmptyReservationReceipt
	if !automatic {
		emptyReceipt, err = runnerReservation(storage.ProjectKey{Project: in.Project}, in).EmptyReceipt(actor.ID, actor.credentialHash)
		if err != nil {
			return nil, err
		}
	}
	lookup := func(tx *sql.Tx, now int64) (taskCommandReceipt[*Dispatch], error) {
		prior, err := readDispatchReservation(ctx, tx, actor, in, fingerprint, automatic, now)
		if err != nil || prior != nil || automatic {
			return taskCommandReceipt[*Dispatch]{result: prior, found: prior != nil}, err
		}
		found, err := emptyReceipt.Read(ctx, sqlite.Receipts(tx))
		return taskCommandReceipt[*Dispatch]{found: found}, err
	}
	readback := func() (taskCommandReceipt[*Dispatch], error) {
		return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (taskCommandReceipt[*Dispatch], error) {
			return lookup(tx, s.now().UnixMilli())
		})
	}
	if !automatic {
		saved, err := readback()
		if err != nil || saved.found {
			return saved.result, err
		}
	}
	var denied bool
	dispatch, err := commandTx(ctx, s.db, in.RequestID, func(tx *sql.Tx) (*Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		saved, err := lookup(tx, now)
		if err != nil || saved.found {
			return saved.result, err
		}
		if automatic {
			allowed, err := sqlite.AutomaticRunnerPermitted(ctx, tx, actor.ID, actor.credentialHash, *automaticTarget, policyVersion, now)
			if err != nil || !allowed {
				return nil, err
			}
			pending, err := sqlite.AutomaticRunnerDispatchPending(ctx, tx, in.Project)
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
		if err != nil {
			return nil, err
		}
		if claim == nil {
			if !automatic {
				return nil, emptyReceipt.Save(ctx, sqlite.Receipts(tx))
			}
			return nil, nil
		}
		result := &Dispatch{TaskID: claim.ID, Attempt: claim.Attempt, Status: "submitting", Title: claim.Title,
			Start: true, Key: randomID(keyPrefix), Target: target, Automatic: automatic}
		result.Input = fmt.Sprintf("Mantis Hub task %s (project %s, attempt %d, dispatch %s)\n\n%s",
			claim.ID, in.Project, claim.Attempt, in.RequestID, claim.Title)
		result.InputDigest = hash(result.Input)
		ref := sqlite.RunnerOutboxRef{Project: in.Project, RequestID: in.RequestID}
		reservation := sqlite.RunnerReservationInsert{
			RunnerOutboxRef: ref, Dispatch: *result, AgentID: actor.ID, Fingerprint: fingerprint, CredentialHash: actor.credentialHash,
		}
		if err := sqlite.InsertRunnerReservation(ctx, tx, reservation); err != nil {
			return nil, err
		}
		if result.KeyedCreation() {
			if err := sqlite.InsertRunnerOutbox(ctx, tx, ref, target.BaseURL, policyVersion); err != nil {
				return nil, err
			}
		}
		return result, nil
	})
	if err == nil && denied {
		return nil, fault("FORBIDDEN", "No enabled binding for the requested execution target.")
	}
	var uncertain *Fault
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return dispatch, err
	}
	saved, readErr := readback()
	var known *Fault
	var knownStorage *storage.TaskClaimError
	if (readErr == nil && saved.found) || errors.As(readErr, &known) || errors.As(readErr, &knownStorage) {
		return saved.result, readErr
	}
	return nil, uncertain
}

// readDispatchReservation verifies the caller and original inputs before replaying a committed dispatch.
func readDispatchReservation(ctx context.Context, tx *sql.Tx, actor Actor, in DispatchInput, fingerprint string, automatic bool, now int64) (*Dispatch, error) {
	existing, err := getDispatch(ctx, tx, in.Project, in.RequestID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	matching, err := existing.requestMatches(in, fingerprint)
	if err != nil {
		return nil, err
	}
	if existing.AgentID != actor.ID || !matching || !existing.acceptsCredential(actor) || existing.Automatic != automatic {
		return nil, fault("CONFLICT", "This dispatch request is associated with another Agent or target.")
	}
	if existing.KeyedCreation() && !existing.CancelRequested && (existing.Status == "submitting" || existing.Status == "unresolved") {
		if err := requireDispatchLease(ctx, tx, existing, now); err != nil {
			return nil, err
		}
	}
	return &existing.Dispatch, nil
}

func validateDispatchReservation(in DispatchInput) error {
	if !validID(in.RequestID) || !validID(in.WorkflowID) || !validID(in.PlatformProject) ||
		(in.Change != "" && !validID(in.Change)) || (in.TaskID != "" && !validID(in.TaskID)) || in.Resume ||
		(in.BindingID != "" && (!validID(in.BindingID) || in.BindingVersion < 1)) ||
		(in.BindingID == "" && in.BindingVersion != 0) || !dispatchEndpoint(in.BaseURL) {
		return fault("VALIDATION", "A request ID, LoopForge URL, workflow and project are required.")
	}
	return nil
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
	ref := RunnerDispatchRef{Project: in.Project, RequestID: in.RequestID}
	terminal := (Dispatch{Status: in.Status}).Terminal()
	var observation string
	var progress Dispatch
	if terminal {
		in.Result = strings.ReplaceAll(in.Result, "\x00", "")
	} else {
		observation = randomID("")
	}
	result, err := commandTx(ctx, s.db, in.RequestID, func(tx *sql.Tx) (Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return Dispatch{}, err
		}
		d, err := readWorkerDispatch(ctx, tx, actor, ref)
		if err != nil {
			return Dispatch{}, err
		}
		if terminal && d.Status == in.Status && d.RunID == in.RunID {
			original, _, err := readRunnerTerminalReceipt(ctx, tx, ref, d, in)
			return original, err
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
			if err := s.renew(ctx, tx, d.TaskID, actor.ID, now, PresenceInput{}); err != nil {
				return Dispatch{}, err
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
		err = sqlite.UpdateRunnerStatus(ctx, tx, sqlite.RunnerOutboxRef(ref), in.Status, in.RunID, observation)
		d.Status, d.RunID = in.Status, in.RunID
		if err != nil {
			return d.Dispatch, err
		}
		if !terminal {
			progress = d.Dispatch
			return d.Dispatch, nil
		}
		if keyed {
			if err := sqlite.CompleteRunnerOutbox(ctx, tx, in.Project, in.RequestID); err != nil {
				return Dispatch{}, err
			}
		}
		return d.Dispatch, saveRunnerTerminalReceipt(ctx, tx, ref, d.Dispatch, in)
	})
	if err == nil || ctx.Err() != nil || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		return result, err
	}
	if !terminal {
		if progress.TaskID == "" {
			return Dispatch{}, err
		}
		confirmed, readErr := authorizedRead(ctx, s, actor, func(tx *sql.Tx) (bool, error) {
			return sqlite.HasDirectRunnerProgress(ctx, tx, sqlite.RunnerOutboxRef(ref), actor.ID, in.Status, in.RunID, observation)
		})
		if readErr != nil && PublicFault(readErr).Code == "UNAUTHORIZED" {
			return Dispatch{}, readErr
		}
		if readErr == nil && confirmed {
			return progress, nil
		}
		return Dispatch{}, err
	}
	return s.reconcileWorkerTerminalDispatch(ctx, actor, ref, in, err)
}

func readWorkerDispatch(ctx context.Context, tx *sql.Tx, actor Actor, ref RunnerDispatchRef) (storedDispatch, error) {
	d, err := getDispatch(ctx, tx, ref.Project, ref.RequestID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && d.AgentID != actor.ID) {
		return storedDispatch{}, fault("NOT_FOUND", "Dispatch not found for this Agent.")
	}
	return d, err
}

func (s *Store) reconcileWorkerTerminalDispatch(ctx context.Context, actor Actor, ref RunnerDispatchRef,
	in DispatchUpdate, uncertain error,
) (Dispatch, error) {
	original, err := authorizedRead(ctx, s, actor, func(tx *sql.Tx) (Dispatch, error) {
		d, err := readWorkerDispatch(ctx, tx, actor, ref)
		if err != nil || !d.Terminal() {
			return Dispatch{}, uncertain
		}
		result, found, err := readRunnerTerminalReceipt(ctx, tx, ref, d, in)
		if !found {
			return Dispatch{}, uncertain
		}
		return result, err
	})
	if err == nil {
		return original, nil
	}
	switch PublicFault(err).Code {
	case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
		return Dispatch{}, err
	default:
		return Dispatch{}, uncertain
	}
}

func requireDispatchLease(ctx context.Context, tx *sql.Tx, dispatch storedDispatch, now int64) error {
	err := sqlite.CheckRunnerTaskLease(ctx, tx, dispatch.RunnerDispatchRecord, now)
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
	if err := sqlite.FinishTaskAttempt(ctx, tx, d.TaskID, actor.ID, taskStatus); err != nil {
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

// VerifiedRunnerObservation formats evidence from the managed platform client
// before the storage authority applies it to a task.
func VerifiedRunnerObservation(in DispatchUpdate) storage.RunnerObservation {
	out := storage.RunnerObservation{RunID: in.RunID, Status: in.Status}
	if (Dispatch{Status: in.Status}).Terminal() {
		in.Result = strings.ReplaceAll(in.Result, "\x00", "")
		out.Evidence = dispatchEvidence(in)
	}
	return out
}
