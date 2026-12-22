// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const defaultPendingReviewPageSize = 50

type pendingReviewPage struct {
	Items      []storage.PendingTaskReview `json:"items"`
	NextCursor string                      `json:"next_cursor,omitempty"`
}

type pendingReviewsReader func(context.Context, Actor, storage.PendingTaskReviewQuery) ([]storage.PendingTaskReview, error)

func registerPendingReviewRoute(mux *http.ServeMux, tenant string, reader pendingReviewsReader) {
	mux.HandleFunc("GET "+APIPrefix+"/projects/{project}/pending-reviews", read(func(ctx context.Context, actor Actor, r *http.Request) (pendingReviewPage, error) {
		project := r.PathValue("project")
		if err := projectAccess(actor, project); err != nil {
			return pendingReviewPage{}, err
		}
		params := r.URL.Query()
		limit := defaultPendingReviewPageSize
		if raw := params.Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 || parsed > storage.MaxPendingReviewPageSize {
				return pendingReviewPage{}, fault("VALIDATION", "Pending review page size must be between 1 and 100.")
			}
			limit = parsed
		}
		// The cursor is a page position, never authorization. The reader validates
		// the presented credential again in the snapshot that supplies the records.
		binding := hash(strings.Join([]string{"pending-reviews", tenant, project, actor.ID, actor.Project, actor.Scope,
			strconv.FormatBool(actor.Owner), strconv.FormatBool(actor.Reviewer)}, "\x00"))
		after, err := pendingReviewAnchor(params.Get("cursor"), binding)
		if err != nil {
			return pendingReviewPage{}, err
		}
		rows, err := reader(ctx, actor, storage.PendingTaskReviewQuery{
			ProjectKey: storage.ProjectKey{Project: project}, Principal: actor.ID, AfterTask: after, PageSize: limit,
		})
		if err != nil {
			return pendingReviewPage{}, err
		}
		page := pendingReviewPage{Items: append([]storage.PendingTaskReview{}, rows[:min(len(rows), limit)]...)}
		if len(rows) > limit {
			page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(binding + ":" + page.Items[limit-1].TaskID))
		}
		return page, nil
	}))
}

func pendingReviewAnchor(cursor, binding string) (string, error) {
	if cursor == "" {
		return "", nil
	}
	if len(cursor) <= 256 {
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		prior, anchor, ok := strings.Cut(string(raw), ":")
		if err == nil && ok && prior == binding && validID(anchor) {
			return anchor, nil
		}
	}
	return "", fault("VALIDATION", "The pending review cursor does not match this project and identity.")
}

func (s *Store) pendingReviews(ctx context.Context, actor Actor, in storage.PendingTaskReviewQuery) ([]storage.PendingTaskReview, error) {
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]storage.PendingTaskReview, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return nil, err
		}
		if !actor.Owner && !actor.Reviewer {
			return nil, nil
		}
		return sqlite.ListPendingReviews(ctx, tx, in.Project, actor.ID, in.AfterTask, in.PageSize+1)
	})
}

func (s *PostgresRuntime) pendingReviews(ctx context.Context, actor Actor, in storage.PendingTaskReviewQuery) ([]storage.PendingTaskReview, error) {
	in.ProjectKey = s.projectKey(in.Project)
	in.Credential = actor.runtimeCredential
	return s.schema.TaskReviews().PendingReviews(ctx, in)
}
