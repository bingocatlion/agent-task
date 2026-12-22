// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) taskQuestions() storage.RuntimeTaskQuestions {
	backend, _ := s.schema.(storage.RuntimeTaskQuestions)
	return backend
}

func (s *PostgresRuntime) questionCommand(actor Actor, ref storage.TaskQuestionAttempt, body, requestID string, input any) (storage.RuntimeTaskQuestionWrite, error) {
	if err := validateTaskQuestionCommand(ref, body, requestID); err != nil {
		return storage.RuntimeTaskQuestionWrite{}, err
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return storage.RuntimeTaskQuestionWrite{}, err
	}
	return storage.RuntimeTaskQuestionWrite{TaskAccess: s.taskAccess(actor, ref.Project, ref.TaskID),
		Attempt: ref.Attempt, LeaseGeneration: ref.LeaseGeneration, Body: body, RequestID: requestID, InputSHA256: hash(string(payload))}, nil
}

func (s *PostgresRuntime) AskTaskQuestion(ctx context.Context, actor Actor, in AskTaskQuestionInput) (storage.TaskQuestionReceipt, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if !validID(in.RecipientID) || in.RecipientID == actor.ID || !validOwnerKey(in.ClaimToken) {
		return storage.TaskQuestionReceipt{}, fault("VALIDATION", "Supply a different recipient and a valid task claim token.")
	}
	command, err := s.questionCommand(actor, in.TaskQuestionAttempt, in.Body, in.RequestID, in)
	if err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	backend := s.taskQuestions()
	if backend == nil {
		return storage.TaskQuestionReceipt{}, unavailableTaskQuestions()
	}
	return backend.AskRuntimeTaskQuestion(ctx, storage.RuntimeTaskQuestionDraft{
		RuntimeTaskQuestionWrite: command, QuestionID: randomID("q_"), ClaimToken: in.ClaimToken, RecipientID: in.RecipientID,
	})
}

func (s *PostgresRuntime) AnswerTaskQuestion(ctx context.Context, actor Actor, in AnswerTaskQuestionInput) (storage.TaskQuestionReceipt, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	if !validID(in.QuestionID) || in.ExpectedVersion <= 0 {
		return storage.TaskQuestionReceipt{}, fault("VALIDATION", "Supply the question ID and the version you inspected.")
	}
	command, err := s.questionCommand(actor, in.TaskQuestionAttempt, in.Body, in.RequestID, in)
	if err != nil {
		return storage.TaskQuestionReceipt{}, err
	}
	backend := s.taskQuestions()
	if backend == nil {
		return storage.TaskQuestionReceipt{}, unavailableTaskQuestions()
	}
	return backend.AnswerRuntimeTaskQuestion(ctx, storage.RuntimeTaskQuestionAnswer{
		RuntimeTaskQuestionWrite: command, QuestionID: in.QuestionID, ExpectedVersion: in.ExpectedVersion,
	})
}

func (s *PostgresRuntime) ListTaskQuestions(ctx context.Context, actor Actor, in ListTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestion], error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, err
	}
	limit, err := questionPageLimit(in.QuestionPageInput)
	if err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, err
	}
	backend := s.taskQuestions()
	if backend == nil {
		return storage.TaskQuestionPage[storage.TaskQuestion]{}, unavailableTaskQuestions()
	}
	items, err := backend.ListRuntimeTaskQuestions(ctx, storage.RuntimeTaskQuestionQuery{
		TaskAccess: s.taskAccess(actor, in.Project, in.TaskID), QuestionID: in.QuestionID, After: in.After, Limit: limit + 1,
	})
	return taskQuestionPage(items, limit, func(q storage.TaskQuestion) string { return q.QuestionID }), err
}

func (s *PostgresRuntime) ListOpenTaskQuestions(ctx context.Context, actor Actor, in ListOpenTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestionSummary], error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, err
	}
	limit, err := questionPageLimit(in.QuestionPageInput)
	if err != nil {
		return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, err
	}
	backend := s.taskQuestions()
	if backend == nil {
		return storage.TaskQuestionPage[storage.TaskQuestionSummary]{}, unavailableTaskQuestions()
	}
	items, err := backend.ListRuntimeOpenTaskQuestions(ctx, storage.RuntimeTaskQuestionQuery{
		TaskAccess: s.taskAccess(actor, in.Project, ""), After: in.After, Limit: limit + 1,
	})
	return taskQuestionPage(items, limit, func(q storage.TaskQuestionSummary) string { return q.QuestionID }), err
}
