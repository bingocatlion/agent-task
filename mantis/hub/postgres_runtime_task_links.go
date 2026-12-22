// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) taskLinks() storage.RuntimeTaskLinks {
	backend, _ := s.schema.(storage.RuntimeTaskLinks)
	return backend
}

func (s *PostgresRuntime) taskLinkCommand(ctx context.Context, actor Actor, refs storage.TaskLinkEndpoints,
	requestID, linkID string, expectedRevision int, input any,
) (storage.RuntimeTaskLinkWrite, error) {
	if err := validateTaskLinkWrite(actor, refs, requestID); err != nil {
		return storage.RuntimeTaskLinkWrite{}, err
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return storage.RuntimeTaskLinkWrite{}, err
	}
	return storage.RuntimeTaskLinkWrite{
		TaskAccess: s.taskAccess(actor, refs.Source.Project, refs.Source.TaskID),
		Target:     refs.Target, PeerCredentialDigest: taskLinkPeerDigest(ctx),
		RequestID: requestID, InputSHA256: hash(string(payload)), LinkID: linkID, ExpectedRevision: expectedRevision,
	}, nil
}

func (s *PostgresRuntime) CreateTaskLink(ctx context.Context, actor Actor, in CreateTaskLinkInput) (storage.TaskLinkReceipt, error) {
	backend := s.taskLinks()
	if backend == nil {
		return storage.TaskLinkReceipt{}, fault("STORAGE_UNAVAILABLE", "Cross-project task links are unavailable on this Hub storage engine.")
	}
	if in.Relation != storage.RelatedTaskLink {
		return storage.TaskLinkReceipt{}, fault("VALIDATION", "Use the related task link relation.")
	}
	cmd, err := s.taskLinkCommand(ctx, actor, in.TaskLinkEndpoints, in.RequestID, randomID("link_"), 0, in)
	if err != nil {
		return storage.TaskLinkReceipt{}, err
	}
	return backend.CreateRuntimeTaskLink(ctx, cmd)
}

func (s *PostgresRuntime) DeleteTaskLink(ctx context.Context, actor Actor, in DeleteTaskLinkInput) (storage.TaskLinkReceipt, error) {
	backend := s.taskLinks()
	if backend == nil {
		return storage.TaskLinkReceipt{}, fault("STORAGE_UNAVAILABLE", "Cross-project task links are unavailable on this Hub storage engine.")
	}
	if !validID(in.LinkID) || in.ExpectedRevision <= 0 {
		return storage.TaskLinkReceipt{}, fault("VALIDATION", "Supply a link ID and its inspected revision.")
	}
	cmd, err := s.taskLinkCommand(ctx, actor, in.TaskLinkEndpoints, in.RequestID, in.LinkID, in.ExpectedRevision, in)
	if err != nil {
		return storage.TaskLinkReceipt{}, err
	}
	return backend.DeleteRuntimeTaskLink(ctx, cmd)
}

func (s *PostgresRuntime) ListTaskLinks(ctx context.Context, actor Actor, in ListTaskLinksInput) (storage.TaskLinkPage, error) {
	if err := validateTaskLinkAnchor(in); err != nil {
		return storage.TaskLinkPage{}, err
	}
	return s.readRuntimeTaskLinks(ctx, actor, in)
}

func (s *PostgresRuntime) taskLinkActivity(ctx context.Context, actor Actor, in TaskLinkActivityInput) (taskLinkActivityPage, error) {
	page, err := s.readRuntimeTaskLinks(ctx, actor, ListTaskLinksInput{
		TaskLinkPageInput: in.TaskLinkPageInput, Anchor: storage.TaskLinkRef{Project: in.Project},
	})
	return taskLinkActivityFromPage(page, err)
}

func (s *PostgresRuntime) readRuntimeTaskLinks(ctx context.Context, actor Actor, in ListTaskLinksInput) (storage.TaskLinkPage, error) {
	backend := s.taskLinks()
	if backend == nil {
		return storage.TaskLinkPage{}, fault("STORAGE_UNAVAILABLE", "Cross-project task links are unavailable on this Hub storage engine.")
	}
	if err := projectAccess(actor, in.Anchor.Project); err != nil {
		return storage.TaskLinkPage{}, err
	}
	query, err := taskLinkPageQuery(in)
	if err != nil {
		return storage.TaskLinkPage{}, err
	}
	items, err := backend.ListRuntimeTaskLinks(ctx, storage.RuntimeTaskLinkRead{
		TaskLinkQuery: query, Tenant: s.tenant, Credential: actor.runtimeCredential, PeerCredentialDigest: taskLinkPeerDigest(ctx),
	})
	if err != nil {
		return storage.TaskLinkPage{}, err
	}
	return paginateTaskLinks(items, query)
}
