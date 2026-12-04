// SPDX-License-Identifier: GPL-3.0-only
package hub

import "context"

func (s *PostgresRuntime) snapshotProject(ctx context.Context, actor Actor, project string) (ProjectSnapshot, error) {
	if err := projectAccess(actor, project); err != nil {
		return ProjectSnapshot{}, err
	}
	snapshot, err := s.schema.SnapshotRuntimeProject(ctx, s.projectKey(project), actor.runtimeCredential)
	if err != nil {
		return ProjectSnapshot{}, err
	}
	return ProjectSnapshot{Tasks: runtimeTasks(snapshot.Tasks), EventCursor: snapshot.Cursor}, nil
}

func (s *PostgresRuntime) pollEvents(ctx context.Context, actor Actor, project string, after int64) (EventPage, error) {
	return s.streamEvents(ctx, actor, project, after, false)
}

func (s *PostgresRuntime) streamEvents(ctx context.Context, actor Actor, project string, after int64, first bool) (EventPage, error) {
	if err := projectAccess(actor, project); err != nil {
		return EventPage{}, err
	}
	page, err := s.schema.ReadRuntimeProjectEvents(ctx, s.projectKey(project), actor.runtimeCredential, after, first)
	if err != nil {
		return EventPage{}, err
	}
	return runtimeEventPage(page), nil
}
