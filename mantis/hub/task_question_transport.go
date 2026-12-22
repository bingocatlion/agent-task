// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

const (
	askTaskQuestionTool        = "ask_task_question"
	answerTaskQuestionTool     = "answer_task_question"
	listTaskQuestionsTool      = "list_task_questions"
	listOpenTaskQuestionsTool  = "list_open_task_questions"
	askTaskQuestionRoute       = "POST " + APIPrefix + "/tasks/questions/ask"
	answerTaskQuestionRoute    = "POST " + APIPrefix + "/tasks/questions/answer"
	listTaskQuestionsRoute     = "POST " + APIPrefix + "/tasks/questions/list"
	listOpenTaskQuestionsRoute = "POST " + APIPrefix + "/tasks/questions/open"
)

type taskQuestionService interface {
	AskTaskQuestion(context.Context, Actor, AskTaskQuestionInput) (storage.TaskQuestionReceipt, error)
	AnswerTaskQuestion(context.Context, Actor, AnswerTaskQuestionInput) (storage.TaskQuestionReceipt, error)
	ListTaskQuestions(context.Context, Actor, ListTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestion], error)
	ListOpenTaskQuestions(context.Context, Actor, ListOpenTaskQuestionsInput) (storage.TaskQuestionPage[storage.TaskQuestionSummary], error)
}

func registerTaskQuestionTools(r *mcpRegistry, s taskQuestionService) {
	tool(r, workerTool, askTaskQuestionTool, "Ask one project recipient a formal question on the current task attempt and lease generation. Reuse request_id for a lost reply.", s.AskTaskQuestion)
	tool(r, writerTool, answerTaskQuestionTool, "Answer a question assigned to this identity at its inspected revision and task attempt. Reuse request_id for a lost reply.", s.AnswerTaskQuestion)
	tool(r, readerTool, listTaskQuestionsTool, "Read questions and answers on an authorized task. Supply question_id to locate a specific record.", s.ListTaskQuestions)
	tool(r, readerTool, listOpenTaskQuestionsTool, "List current project questions assigned to this identity that can still be answered.", s.ListOpenTaskQuestions)
}

func registerTaskQuestionRoutes(m *http.ServeMux, s taskQuestionService) {
	// Up to six JSON bytes per decoded byte, plus lease and question coordinates.
	const commandLimit = 100 << 10
	m.HandleFunc(askTaskQuestionRoute, limitedAction(commandLimit, s.AskTaskQuestion))
	m.HandleFunc(answerTaskQuestionRoute, limitedAction(commandLimit, s.AnswerTaskQuestion))
	m.HandleFunc(listTaskQuestionsRoute, limitedAction(4<<10, s.ListTaskQuestions))
	m.HandleFunc(listOpenTaskQuestionsRoute, limitedAction(4<<10, s.ListOpenTaskQuestions))
}

func registerUnavailableTaskQuestionRoutes(m *http.ServeMux) {
	unavailable := func(w http.ResponseWriter, _ *http.Request) {
		writeFault(w, unavailableTaskQuestions())
	}
	m.HandleFunc(askTaskQuestionRoute, unavailable)
	m.HandleFunc(answerTaskQuestionRoute, unavailable)
	m.HandleFunc(listTaskQuestionsRoute, unavailable)
	m.HandleFunc(listOpenTaskQuestionsRoute, unavailable)
}

func unavailableTaskQuestions() error {
	return fault("STORAGE_UNAVAILABLE", "Formal task questions are unavailable on this Hub storage engine.")
}
