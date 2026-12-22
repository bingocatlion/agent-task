// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

// TaskQuestionAttempt identifies the exact execution that raised a question.
type TaskQuestionAttempt struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	Attempt         int    `json:"attempt"`
	LeaseGeneration int64  `json:"lease_generation"`
}

// TaskQuestionReceipt identifies a committed revision without exposing text.
type TaskQuestionReceipt struct {
	TaskQuestionAttempt
	QuestionID string `json:"question_id"`
	Version    int    `json:"version"`
}

// TaskQuestionSummary is the authorized inbox item and its task address.
type TaskQuestionSummary struct {
	TaskQuestionReceipt
	AuthorID    string    `json:"author_id"`
	SessionID   string    `json:"session_id"`
	RecipientID string    `json:"recipient_id"`
	CreatedAt   time.Time `json:"created_at"`
}

type TaskQuestion struct {
	TaskQuestionSummary
	State      string     `json:"state"`
	Body       string     `json:"body"`
	Answer     string     `json:"answer,omitempty"`
	AnsweredAt *time.Time `json:"answered_at,omitempty"`
}

type TaskQuestionPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

const (
	AskTaskQuestionCommand    = "ask-task-question"
	AnswerTaskQuestionCommand = "answer-task-question"
)

type RuntimeTaskQuestionWrite struct {
	TaskAccess
	Attempt         int
	LeaseGeneration int64
	Body, RequestID string
	InputSHA256     string
}

func (in RuntimeTaskQuestionWrite) QuestionAttempt() TaskQuestionAttempt {
	return TaskQuestionAttempt{Project: in.Project, TaskID: in.TaskID, Attempt: in.Attempt, LeaseGeneration: in.LeaseGeneration}
}

type RuntimeTaskQuestionDraft struct {
	RuntimeTaskQuestionWrite
	QuestionID, ClaimToken, RecipientID string
}

type RuntimeTaskQuestionAnswer struct {
	RuntimeTaskQuestionWrite
	QuestionID      string
	ExpectedVersion int
}

type RuntimeTaskQuestionQuery struct {
	TaskAccess
	QuestionID, After string
	Limit             int
}

type RuntimeTaskQuestions interface {
	AskRuntimeTaskQuestion(context.Context, RuntimeTaskQuestionDraft) (TaskQuestionReceipt, error)
	AnswerRuntimeTaskQuestion(context.Context, RuntimeTaskQuestionAnswer) (TaskQuestionReceipt, error)
	ListRuntimeTaskQuestions(context.Context, RuntimeTaskQuestionQuery) ([]TaskQuestion, error)
	ListRuntimeOpenTaskQuestions(context.Context, RuntimeTaskQuestionQuery) ([]TaskQuestionSummary, error)
}

// RuntimeSessionRegistration comes from the server's trusted account mapping.
type RuntimeSessionRegistration struct {
	OwnerUserID, SessionID, Source, DefinitionID string
}

type RuntimeSessionInstances interface {
	RegisterRuntimeSession(context.Context, RuntimeAgentCreation, RuntimeSessionRegistration) (RuntimeIssuedCredential, error)
	ReportRuntimeSession(context.Context, ProjectKey, string, bool) error
}
