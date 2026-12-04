// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) releaseTask(ctx context.Context, actor Actor, in ReleaseTaskInput) (TaskDetail, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskRelease(actor, in); err != nil {
		return TaskDetail{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	out, err := s.schema.ReleaseRuntimeTask(ctx, storage.RuntimeTaskRelease{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: s.taskAccess(actor, in.Project, in.TaskID), ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration},
		ExpectedVersion: in.ExpectedVersion, RequestID: in.RequestID, Reason: in.Reason, InputSHA256: hash(string(payload)),
	})
	return runtimeTaskCommandResult(out, err)
}

func (s *PostgresRuntime) addTaskNote(ctx context.Context, actor Actor, in TaskNoteInput) (TaskDetail, error) {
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
	out, err := s.schema.AddRuntimeTaskNote(ctx, storage.RuntimeTaskNoteInput{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: s.taskAccess(actor, in.Project, in.TaskID), ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration},
		Kind:            in.Kind, Body: in.Body, RequestID: in.RequestID, InputSHA256: hash(string(payload)),
	})
	return runtimeTaskCommandResult(out, err)
}
