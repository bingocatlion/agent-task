// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type CreateTaskLinkInput struct {
	storage.TaskLinkEndpoints
	Relation  string `json:"relation"`
	RequestID string `json:"request_id"`
}

type DeleteTaskLinkInput struct {
	storage.TaskLinkEndpoints
	LinkID           string `json:"link_id"`
	ExpectedRevision int    `json:"expected_revision"`
	RequestID        string `json:"request_id"`
}

type TaskLinkPageInput struct {
	After string `json:"after,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

type ListTaskLinksInput struct {
	TaskLinkPageInput
	Anchor storage.TaskLinkRef `json:"anchor"`
	LinkID string              `json:"link_id,omitempty"`
}

type TaskLinkActivityInput struct {
	TaskLinkPageInput
	Project string `json:"project"`
}

type taskLinkActivity struct {
	storage.TaskLink
	Kind string `json:"kind"`
}

type taskLinkActivityPage struct {
	Items      []taskLinkActivity `json:"items"`
	NextCursor string             `json:"next_cursor,omitempty"`
}

type taskLinkPeerCredential struct {
	project, policy string
}

func readTaskLinkPeer(ctx context.Context, tx *sql.Tx, actor Actor, now int64) (taskLinkPeerCredential, error) {
	digest := taskLinkPeerDigest(ctx)
	if digest == "" {
		return taskLinkPeerCredential{}, nil
	}
	project, policy, err := sqlite.ReadTaskLinkPeerPolicy(ctx, tx, actor.ID, actor.Project,
		digest, storage.CredentialRequestChannel(ctx), now)
	if errors.Is(err, sql.ErrNoRows) {
		return taskLinkPeerCredential{}, nil
	}
	return taskLinkPeerCredential{project: project, policy: policy}, err
}

func (s *Store) CreateTaskLink(ctx context.Context, actor Actor, in CreateTaskLinkInput) (storage.TaskLinkReceipt, error) {
	if in.Relation != storage.RelatedTaskLink {
		return storage.TaskLinkReceipt{}, fault("VALIDATION", "Use the related task link relation.")
	}
	return s.writeTaskLink(ctx, actor, in.TaskLinkEndpoints, storage.CreateTaskLinkCommand, in.RequestID, in,
		func(tx *sql.Tx, now int64) (storage.TaskLinkReceipt, error) {
			link := storage.TaskLink{TaskLinkEndpoints: in.TaskLinkEndpoints,
				TaskLinkReceipt: storage.TaskLinkReceipt{LinkID: randomID("link_")},
				Relation:        in.Relation, CreatedBy: actor.ID, CreatedAt: time.UnixMilli(now).UTC()}
			return sqlite.CreateTaskLink(ctx, tx, link)
		})
}

func (s *Store) DeleteTaskLink(ctx context.Context, actor Actor, in DeleteTaskLinkInput) (storage.TaskLinkReceipt, error) {
	if !validID(in.LinkID) || in.ExpectedRevision <= 0 {
		return storage.TaskLinkReceipt{}, fault("VALIDATION", "Supply a link ID and its inspected revision.")
	}
	return s.writeTaskLink(ctx, actor, in.TaskLinkEndpoints, storage.DeleteTaskLinkCommand, in.RequestID, in,
		func(tx *sql.Tx, now int64) (storage.TaskLinkReceipt, error) {
			out, err := sqlite.DeleteTaskLink(ctx, tx, in.TaskLinkEndpoints, in.LinkID, in.ExpectedRevision, actor.ID, now)
			if errors.Is(err, sql.ErrNoRows) {
				err = fault("NOT_FOUND", "Task link not found.")
			}
			return out, err
		})
}

func validateTaskLinkWrite(actor Actor, refs storage.TaskLinkEndpoints, requestID string) error {
	if err := writeAccess(actor, refs.Source.Project); err != nil {
		return err
	}
	if !validID(refs.Source.TaskID) || !validID(refs.Target.Project) || !validID(refs.Target.TaskID) ||
		refs.Source.Project == refs.Target.Project || !validID(requestID) {
		return fault("VALIDATION", "Supply both task addresses in different projects and a stable request ID.")
	}
	return nil
}

func taskLinkPeerDigest(ctx context.Context) string {
	digest, _ := ctx.Value(taskLinkPeerDigestKey{}).(string)
	return digest
}

func (s *Store) writeTaskLink(ctx context.Context, actor Actor, refs storage.TaskLinkEndpoints, kind, requestID string,
	input any, apply func(*sql.Tx, int64) (storage.TaskLinkReceipt, error),
) (storage.TaskLinkReceipt, error) {
	if err := validateTaskLinkWrite(actor, refs, requestID); err != nil {
		return storage.TaskLinkReceipt{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, refs.Source.Project, refs.Source.TaskID, storage.CredentialTaskLink)
	payload, err := json.Marshal(input)
	if err != nil {
		return storage.TaskLinkReceipt{}, err
	}
	key := storage.CommandKey{Project: refs.Source.Project, Principal: actor.ID, Kind: kind, RequestID: requestID}
	fingerprint := hash(string(payload))
	return runKeyedReceiptCommand(ctx, s, actor, requestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.TaskLinkReceipt, error) {
		now := s.now().UnixMilli()
		if err := authorizeTaskWrite(ctx, tx, actor, now); err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		if !actor.Owner {
			peer, err := readTaskLinkPeer(ctx, tx, actor, now)
			if err != nil {
				return storage.TaskLinkReceipt{}, err
			}
			check := storage.WithTaskCredentialOperation(ctx, refs.Target.Project, refs.Target.TaskID, storage.CredentialTaskRead)
			if peer.project != refs.Target.Project || !storage.AllowsCredentialOperation(check, peer.policy, peer.project) {
				return storage.TaskLinkReceipt{}, fault("FORBIDDEN", "A current credential for the same identity must allow reading the other task.")
			}
		}
		for _, ref := range []storage.TaskLinkRef{refs.Source, refs.Target} {
			if _, err := readSQLiteTask(ctx, tx, ref.Project, ref.TaskID); err != nil {
				return storage.TaskLinkReceipt{}, err
			}
		}
		prior, err := readTaskCommandReceipt[storage.TaskLinkReceipt](ctx, receipts, key, fingerprint)
		if err != nil || prior.found {
			return prior.result, err
		}
		out, err := apply(tx, now)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		return out, receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
}

func (s *Store) ListTaskLinks(ctx context.Context, actor Actor, in ListTaskLinksInput) (storage.TaskLinkPage, error) {
	if err := validateTaskLinkAnchor(in); err != nil {
		return storage.TaskLinkPage{}, err
	}
	return s.readTaskLinks(ctx, actor, in)
}

func validateTaskLinkAnchor(in ListTaskLinksInput) error {
	if !validID(in.Anchor.TaskID) || (in.LinkID != "" && (!validID(in.LinkID) || in.After != "")) {
		return fault("VALIDATION", "Supply an anchor task and either a link ID or a page cursor.")
	}
	return nil
}

func (s *Store) taskLinkActivity(ctx context.Context, actor Actor, in TaskLinkActivityInput) (taskLinkActivityPage, error) {
	page, err := s.readTaskLinks(ctx, actor, ListTaskLinksInput{
		TaskLinkPageInput: in.TaskLinkPageInput, Anchor: storage.TaskLinkRef{Project: in.Project},
	})
	return taskLinkActivityFromPage(page, err)
}

func taskLinkActivityFromPage(page storage.TaskLinkPage, err error) (taskLinkActivityPage, error) {
	if err != nil {
		return taskLinkActivityPage{}, err
	}
	items := make([]taskLinkActivity, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, taskLinkActivity{TaskLink: item, Kind: storage.CreateTaskLinkCommand})
	}
	return taskLinkActivityPage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *Store) readTaskLinks(ctx context.Context, actor Actor, in ListTaskLinksInput) (storage.TaskLinkPage, error) {
	if err := projectAccess(actor, in.Anchor.Project); err != nil {
		return storage.TaskLinkPage{}, err
	}
	pageQuery, err := taskLinkPageQuery(in)
	if err != nil {
		return storage.TaskLinkPage{}, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if in.Anchor.TaskID != "" {
		ctx = storage.WithTaskCredentialOperation(ctx, in.Anchor.Project, in.Anchor.TaskID, storage.CredentialTaskRead)
	}
	query := sqlite.TaskLinkQuery{TaskLinkQuery: pageQuery, Owner: actor.Owner}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (storage.TaskLinkPage, error) {
		if in.Anchor.TaskID == "" {
			if err := requireProject(ctx, tx, in.Anchor.Project); err != nil {
				return storage.TaskLinkPage{}, err
			}
		} else if _, err := readSQLiteTask(ctx, tx, in.Anchor.Project, in.Anchor.TaskID); err != nil {
			return storage.TaskLinkPage{}, err
		}
		if !actor.Owner {
			peer, err := readTaskLinkPeer(ctx, tx, actor, s.now().UnixMilli())
			if err != nil {
				return storage.TaskLinkPage{}, err
			}
			if peer.project == "" {
				if in.LinkID != "" {
					return storage.TaskLinkPage{}, fault("NOT_FOUND", "Task link not found.")
				}
				return storage.TaskLinkPage{Items: []storage.TaskLink{}}, nil
			}
			query.PeerProject = peer.project
			query.PeerTaskIDs, err = peerTaskReadIDs(ctx, peer.policy)
			if err != nil {
				return storage.TaskLinkPage{}, err
			}
		}
		items, err := sqlite.ListTaskLinks(ctx, tx, query)
		if err != nil {
			return storage.TaskLinkPage{}, err
		}
		return paginateTaskLinks(items, pageQuery)
	})
}

func paginateTaskLinks(items []storage.TaskLink, query storage.TaskLinkQuery) (storage.TaskLinkPage, error) {
	if query.LinkID != "" && len(items) == 0 {
		return storage.TaskLinkPage{}, fault("NOT_FOUND", "Task link not found.")
	}
	page := storage.TaskLinkPage{Items: items}
	if len(items) == query.Limit {
		page.Items = items[:query.Limit-1]
		last := page.Items[len(page.Items)-1]
		page.NextCursor = base64.RawURLEncoding.EncodeToString(
			[]byte(strconv.FormatInt(last.CreatedAt.UnixMilli(), 10) + ":" + last.LinkID))
	}
	return page, nil
}

// Filter peer task IDs before pagination so an omitted link cannot affect
// the visible page length or create a continuation cursor.
func peerTaskReadIDs(ctx context.Context, policy string) (string, error) {
	ids, err := storage.TaskLinkReadIDs(ctx, policy)
	if err != nil || ids == nil {
		return "", err
	}
	encoded, err := json.Marshal(ids)
	return string(encoded), err
}

func taskLinkPageQuery(in ListTaskLinksInput) (storage.TaskLinkQuery, error) {
	limit := in.Limit
	if limit < 0 || limit > 50 || len(in.After) > 256 {
		return storage.TaskLinkQuery{}, fault("VALIDATION", "Supply a valid link cursor and a limit up to 50.")
	}
	if limit == 0 {
		limit = 20
	}
	query := storage.TaskLinkQuery{Anchor: in.Anchor, LinkID: in.LinkID, Limit: limit + 1}
	if in.After == "" {
		return query, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(in.After)
	if err != nil {
		return storage.TaskLinkQuery{}, fault("VALIDATION", "Supply a valid task link cursor.")
	}
	stamp, id, ok := strings.Cut(string(decoded), ":")
	at, err := strconv.ParseInt(stamp, 10, 64)
	if !ok || err != nil || !validID(id) {
		return storage.TaskLinkQuery{}, fault("VALIDATION", "Supply a valid task link cursor.")
	}
	query.BeforeAt, query.BeforeID = at, id
	return query, nil
}
