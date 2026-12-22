// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type AskTaskQuestionInput struct {
	storage.TaskQuestionAttempt
	ClaimToken  string `json:"claim_token"`
	RecipientID string `json:"recipient_id"`
	Body        string `json:"body"`
	RequestID   string `json:"request_id"`
}

type AnswerTaskQuestionInput struct {
	storage.TaskQuestionAttempt
	QuestionID      string `json:"question_id"`
	ExpectedVersion int    `json:"expected_version"`
	Body            string `json:"body"`
	RequestID       string `json:"request_id"`
}

type QuestionPageInput struct {
	After string `json:"after,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

type ListTaskQuestionsInput struct {
	QuestionPageInput
	Project    string `json:"project"`
	TaskID     string `json:"task_id"`
	QuestionID string `json:"question_id,omitempty"`
}

type ListOpenTaskQuestionsInput struct {
	QuestionPageInput
	Project string `json:"project"`
}

// AskTaskQuestion records a formal question without extending the author's lease.
func (s *Store) AskTaskQuestion(ctx context.Context, actor Actor, in AskTaskQuestionInput) (storage.TaskQuestionReceipt, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if err := validateTaskQuestionCommand(in.TaskQuestionAttempt, in.Body, in.RequestID); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if !validID(in.RecipientID) || in.RecipientID == actor.ID || !validOwnerKey(in.ClaimToken) {
		return storage.TaskQuestionReceipt{}, fault("VALIDATION", "Supply a different recipient and a valid task claim token.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskAsk)
	lease := LeaseInput{Project: in.Project, TaskID: in.TaskID, LeaseGeneration: in.LeaseGeneration, ClaimToken: in.ClaimToken}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "ask-task-question", RequestID: in.RequestID}
	return runTaskQuestionCommand(ctx, s, actor, key, in, func(tx *sql.Tx, now int64) (storage.TaskQuestionReceipt, error) {
		if err := s.requireLease(ctx, tx, actor, lease, now); err != nil {
			return storage.TaskQuestionReceipt{}, err
		}
		task, err := readSQLiteTask(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return storage.TaskQuestionReceipt{}, err
		}
		if task.Attempt != in.Attempt {
			return storage.TaskQuestionReceipt{}, fault("LEASE_LOST", "The question belongs to a different task attempt.")
		}
		session, err := sqlite.ReadQuestionSession(ctx, tx, in.Project, actor.ID)
		if errors.Is(err, sql.ErrNoRows) {
			return storage.TaskQuestionReceipt{}, fault("FORBIDDEN", "A live registered session is required for formal questions.")
		}
		if err != nil {
			return storage.TaskQuestionReceipt{}, err
		}
		allowed, err := sqlite.CanReceiveTaskQuestion(ctx, tx, in.Project, in.TaskID, in.RecipientID, now)
		if err != nil {
			return storage.TaskQuestionReceipt{}, err
		}
		if !allowed {
			return storage.TaskQuestionReceipt{}, fault("FORBIDDEN", "This recipient cannot respond in the project.")
		}
		receipt := storage.TaskQuestionReceipt{TaskQuestionAttempt: in.TaskQuestionAttempt, QuestionID: randomID("q_"), Version: 1}
		q := storage.TaskQuestion{TaskQuestionSummary: storage.TaskQuestionSummary{
			TaskQuestionReceipt: receipt, AuthorID: actor.ID, SessionID: session, RecipientID: in.RecipientID, CreatedAt: time.UnixMilli(now).UTC(),
		}, Body: in.Body}
		return receipt, sqlite.InsertTaskQuestion(ctx, tx, q)
	})
}

func (s *Store) AnswerTaskQuestion(ctx context.Context, actor Actor, in AnswerTaskQuestionInput) (storage.TaskQuestionReceipt, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if err := validateTaskQuestionCommand(in.TaskQuestionAttempt, in.Body, in.RequestID); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if !validID(in.QuestionID) || in.ExpectedVersion <= 0 {
		return storage.TaskQuestionReceipt{}, fault("VALIDATION", "Supply the question ID and the version you inspected.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskAnswer)
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "answer-task-question", RequestID: in.RequestID}
	return runTaskQuestionCommand(ctx, s, actor, key, in, func(tx *sql.Tx, now int64) (storage.TaskQuestionReceipt, error) {
		q, state, err := sqlite.ReadTaskQuestionForAnswer(ctx, tx, in.Project, in.TaskID, in.QuestionID, actor.ID, now)
		if errors.Is(err, sql.ErrNoRows) {
			return storage.TaskQuestionReceipt{}, fault("NOT_FOUND", "No question assigned to this identity was found.")
		}
		if err != nil {
			return storage.TaskQuestionReceipt{}, err
		}
		if q.TaskQuestionAttempt != in.TaskQuestionAttempt || state == "stale" {
			return storage.TaskQuestionReceipt{}, fault("LEASE_LOST", "The question's task attempt or generation is no longer active.")
		}
		if state != "open" || q.Version != in.ExpectedVersion {
			return storage.TaskQuestionReceipt{}, fault("CONFLICT", "The question version changed or an answer was already recorded.")
		}
		q.Version++
		return q, sqlite.AnswerTaskQuestion(ctx, tx, q.QuestionID, in.Body, now)
	})
}

func validateTaskQuestionCommand(ref storage.TaskQuestionAttempt, body, requestID string) error {
	if !validID(ref.TaskID) || ref.Attempt <= 0 || ref.LeaseGeneration <= 0 || !validID(requestID) {
		return fault("VALIDATION", "Supply the task, current attempt, lease generation and a valid request ID.")
	}
	if !validateNote(body) || !storage.ValidTaskText(body) {
		return fault("VALIDATION", "Supply non-empty UTF-8 text up to 16 KiB.")
	}
	return nil
}

// Only the non-sensitive command receipt can be replayed once a lease ends.
// executeTaskCommand rechecks identity and exact operation on every replay and write.
func runTaskQuestionCommand[In any](ctx context.Context, s *Store, actor Actor, key storage.CommandKey, in In,
	run func(*sql.Tx, int64) (storage.TaskQuestionReceipt, error),
) (storage.TaskQuestionReceipt, error) {
	payload, err := json.Marshal(in)
	if err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	return executeTaskCommand(ctx, s, actor, key, payload, run)
}

func (s *Store) ListTaskQuestions(ctx context.Context, actor Actor, in ListTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestion], error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, err
	}
	if !validID(in.TaskID) || (in.QuestionID != "" && (!validID(in.QuestionID) || in.After != "")) {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, fault("VALIDATION", "Supply a valid task and either a question or a cursor.")
	}
	limit, err := questionPageLimit(in.QuestionPageInput)
	if err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (storage.TaskQuestionPage[storage.TaskQuestion], error) {
		if _, err := readSQLiteTask(ctx, tx, in.Project, in.TaskID); err != nil {
			return storage.TaskQuestionPage[storage.TaskQuestion]{}, err
		}
		items, err := sqlite.ListTaskQuestions(ctx, tx, in.Project, in.TaskID, in.QuestionID, in.After, limit+1, s.now().UnixMilli())
		if err == nil && in.QuestionID != "" && len(items) == 0 {
			err = fault("NOT_FOUND", "The question was not found on this task.")
		}
		return taskQuestionPage(items, limit, func(q storage.TaskQuestion) string { return q.QuestionID }), err
	})
}

func (s *Store) ListOpenTaskQuestions(ctx context.Context, actor Actor, in ListOpenTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestionSummary], error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, err
	}
	limit, err := questionPageLimit(in.QuestionPageInput)
	if err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, err
	}
	// A credential allowlist addresses specific tasks and cannot authorize the project inbox.
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (storage.TaskQuestionPage[storage.TaskQuestionSummary], error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, err
		}
		if !actor.Owner && actor.Scope == "read" {
			return storage.TaskQuestionPage[storage.TaskQuestionSummary]{Items: []storage.TaskQuestionSummary{}}, nil
		}
		items, err := sqlite.ListOpenTaskQuestions(ctx, tx, in.Project, actor.ID, in.After, limit+1, s.now().UnixMilli())
		return taskQuestionPage(items, limit, func(q storage.TaskQuestionSummary) string { return q.QuestionID }), err
	})
}

func questionPageLimit(in QuestionPageInput) (int, error) {
	if (in.After != "" && !validID(in.After)) || in.Limit < 0 || in.Limit > 50 {
		return 0, fault("VALIDATION", "Supply a valid question cursor and a limit up to 50.")
	}
	if in.Limit == 0 {
		return 20, nil
	}
	return in.Limit, nil
}

func taskQuestionPage[T any](items []T, limit int, id func(T) string) storage.TaskQuestionPage[T] {
	if len(items) > limit {
		return storage.TaskQuestionPage[T]{Items: items[:limit], NextCursor: id(items[limit-1])}
	}
	return storage.TaskQuestionPage[T]{Items: items}
}
