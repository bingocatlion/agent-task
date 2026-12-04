package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const progressNoteKind = "progress"

// HeartbeatInput accepts the published lease coordinates and optional progress.
type HeartbeatInput struct {
	LeaseInput
	PresenceInput
	Progress  string `json:"progress,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

// TaskNoteInput can annotate a task. Agent notes on claimed work require the
// active lease, which is renewed in the same transaction as the note.
type TaskNoteInput struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	ClaimToken      string `json:"claim_token,omitempty"`
	LeaseGeneration int64  `json:"lease_generation,omitempty"`
	Kind            string `json:"kind"`
	Body            string `json:"body"`
	RequestID       string `json:"request_id,omitempty"`
}

// Heartbeat preserves the lease-only API used by embedded Go callers.
func (s *Store) Heartbeat(ctx context.Context, actor Actor, in LeaseInput) (TaskDetail, error) {
	return s.HeartbeatWithProgress(ctx, actor, HeartbeatInput{LeaseInput: in})
}

// HeartbeatWithProgress atomically renews a lease and records available progress.
func (s *Store) HeartbeatWithProgress(ctx context.Context, actor Actor, in HeartbeatInput) (TaskDetail, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskHeartbeat)
	if err := workerAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if utf8.RuneCountInString(in.Progress) > storage.TaskProgressLimit || len(in.Model) > 128 || len(in.Machine) > 128 {
		return TaskDetail{}, fault("VALIDATION", "Progress must be at most 500 characters. Machine and model must be at most 128 bytes.")
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return TaskDetail{}, err
	}
	renew := func(tx *sql.Tx, now int64) (TaskDetail, error) {
		if err := s.requireLease(ctx, tx, actor, in.LeaseInput, now); err != nil {
			return TaskDetail{}, err
		}
		if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, in.PresenceInput); err != nil {
			return TaskDetail{}, err
		}
		if body := strings.TrimSpace(in.Progress); body != "" {
			if err := saveHeartbeatProgress(ctx, tx, actor, in.LeaseInput, body, now); err != nil {
				return TaskDetail{}, err
			}
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	}
	if in.RequestID == "" {
		return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDetail, error) {
			return renew(tx, s.now().UnixMilli())
		})
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: storage.TaskHeartbeatCommand, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, renew)
}

// saveHeartbeatProgress stores at most one incidental progress note per
// task and Agent in each ten-minute window.
func saveHeartbeatProgress(ctx context.Context, tx *sql.Tx, actor Actor, in LeaseInput, body string, now int64) error {
	recent, err := sqlite.HasRecentTaskProgress(ctx, tx, in.TaskID, actor.ID, now-storage.TaskProgressInterval.Milliseconds())
	if err != nil || recent {
		return err
	}
	return appendTaskNote(ctx, tx, actor.ID, TaskNoteInput{
		Project: in.Project, TaskID: in.TaskID, Kind: progressNoteKind, Body: body,
	}, "doing", now)
}

// AddTaskNote records a user-authored note and renews authenticated work.
func (s *Store) AddTaskNote(ctx context.Context, actor Actor, in TaskNoteInput) (TaskDetail, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskNote)
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskNote(in); err != nil {
		return TaskDetail{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: storage.TaskNoteCommand, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		task, err := sqlite.ReadTaskLifecycle(ctx, tx, in.Project, in.TaskID)
		if errors.Is(err, sql.ErrNoRows) {
			return TaskDetail{}, fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return TaskDetail{}, err
		}
		if task.HumanOnly && !actor.Owner {
			return TaskDetail{}, fault("FORBIDDEN", "Only the Owner can annotate a human-only task.")
		}
		if in.ClaimToken != "" || in.LeaseGeneration != 0 || (!actor.Owner && (task.Status == "doing" || in.Kind == progressNoteKind)) {
			if err := s.requireLease(ctx, tx, actor, LeaseInput{
				Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration,
			}, now); err != nil {
				return TaskDetail{}, err
			}
			if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, PresenceInput{}); err != nil {
				return TaskDetail{}, err
			}
		}
		if err := appendTaskNote(ctx, tx, actor.ID, in, task.Status, now); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func validateTaskNote(in TaskNoteInput) error {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	if !validID(in.TaskID) || !validateNote(in.Body) {
		return fault("VALIDATION", "Supply a valid task and non-empty note up to 16 KiB.")
	}
	switch in.Kind {
	case progressNoteKind, "decision", "question", "review":
		return nil
	default:
		return fault("VALIDATION", "Use a progress, decision, question or review note.")
	}
}

// appendTaskNote makes the note and its project change visible together.
func appendTaskNote(ctx context.Context, tx *sql.Tx, author string, in TaskNoteInput, status string, now int64) error {
	if err := note(ctx, tx, in.TaskID, author, in.Kind, in.Body, now); err != nil {
		return err
	}
	return event(ctx, tx, in.Project, in.TaskID, author, "task_note_added", status, now)
}
