// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"os"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func saveAssistantTask(st *repo.Store, userID int64, task assistantTask) error {
	if st == nil {
		return os.ErrInvalid
	}
	if task.ID == "" {
		task.ID = newAssistantTaskID()
	}
	if task.UpdatedAt.IsZero() {
		task.UpdatedAt = time.Now().UTC()
	}
	return st.PutAssistantTask(userID, task)
}

type assistantDueTask struct {
	UserID int64
	Task   assistantTask
}

func listDueAssistantTasks(st assistantstore.ScheduledTasks, now time.Time) []assistantDueTask {
	due, _ := st.DueAssistantTasks(now)
	out := make([]assistantDueTask, 0, len(due))
	for _, task := range due {
		out = append(out, assistantDueTask{UserID: task.UserID, Task: task})
	}
	return out
}

func assistantTaskDue(task assistantTask, now time.Time) bool {
	return assistantstore.TaskClaimable(task, time.Time{}, now, assistantstore.TaskScheduled)
}

func (h *assistantHandlers) runStoredAssistantTask(user domain.User, task assistantTask) {
	if claimed, ok, err := h.claimAssistantTask(user.ID, task.ID, time.Now().UTC(), assistantstore.TaskManual); err == nil && ok {
		h.runClaimedAssistantTask(user, claimed)
	}
}
