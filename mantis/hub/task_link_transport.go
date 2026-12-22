// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const (
	taskLinkPeerHeader    = "X-Mantis-Peer-Authorization"
	createTaskLinkTool    = "create_task_link"
	deleteTaskLinkTool    = "delete_task_link"
	listTaskLinksTool     = "list_task_links"
	taskLinkActivityTool  = "list_task_link_activity"
	createTaskLinkRoute   = "POST " + APIPrefix + "/tasks/links/create"
	deleteTaskLinkRoute   = "POST " + APIPrefix + "/tasks/links/delete"
	listTaskLinksRoute    = "POST " + APIPrefix + "/tasks/links/list"
	resolveTaskLinkRoute  = "GET " + APIPrefix + "/projects/{project}/tasks/{task}/links/{link}"
	taskLinkActivityRoute = "POST " + APIPrefix + "/projects/task-link-activity"
)

type taskLinkPeerDigestKey struct{}

// The peer bearer stays in the HTTP transport. Only its digest reaches
// tool dispatch, and the header is removed from the nested request.
func withTaskLinkPeer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values(taskLinkPeerHeader)
		if len(values) == 0 {
			next.ServeHTTP(w, r)
			return
		}
		ctx := r.Context()
		if len(values) == 1 {
			kind, token, ok := strings.Cut(values[0], " ")
			if ok && strings.EqualFold(kind, "Bearer") && validOwnerKey(token) {
				ctx = context.WithValue(ctx, taskLinkPeerDigestKey{}, hash(token))
			}
		}
		request := r.Clone(ctx)
		request.Header.Del(taskLinkPeerHeader)
		next.ServeHTTP(w, request)
	})
}

type taskLinkService interface {
	CreateTaskLink(context.Context, Actor, CreateTaskLinkInput) (storage.TaskLinkReceipt, error)
	DeleteTaskLink(context.Context, Actor, DeleteTaskLinkInput) (storage.TaskLinkReceipt, error)
	ListTaskLinks(context.Context, Actor, ListTaskLinksInput) (storage.TaskLinkPage, error)
	taskLinkActivity(context.Context, Actor, TaskLinkActivityInput) (taskLinkActivityPage, error)
}

func registerTaskLinkTools(r *mcpRegistry, s taskLinkService) {
	tool(r, writerTool, createTaskLinkTool, "Link two original tasks with current access to both projects. Send any peer credential in the HTTP header. Reuse request_id after a lost reply.", s.CreateTaskLink)
	tool(r, writerTool, deleteTaskLinkTool, "Remove a link using its original endpoints and inspected revision. Reuse request_id after a lost reply.", s.DeleteTaskLink)
	tool(r, readerTool, listTaskLinksTool, "Read visible links from either original task. Supply link_id to locate one link.", s.ListTaskLinks)
	tool(r, readerTool, taskLinkActivityTool, "Read currently visible cross-project link activity for the selected project.", s.taskLinkActivity)
}

func registerTaskLinkRoutes(m *http.ServeMux, s taskLinkService) {
	const limit = 4 << 10
	m.Handle(createTaskLinkRoute, withTaskLinkPeer(limitedAction(limit, s.CreateTaskLink)))
	m.Handle(deleteTaskLinkRoute, withTaskLinkPeer(limitedAction(limit, s.DeleteTaskLink)))
	m.Handle(listTaskLinksRoute, withTaskLinkPeer(limitedAction(limit, s.ListTaskLinks)))
	m.Handle(taskLinkActivityRoute, withTaskLinkPeer(limitedAction(limit, s.taskLinkActivity)))
	m.Handle(resolveTaskLinkRoute, withTaskLinkPeer(read(func(ctx context.Context, actor Actor, r *http.Request) (storage.TaskLink, error) {
		page, err := s.ListTaskLinks(ctx, actor, ListTaskLinksInput{
			Anchor: storage.TaskLinkRef{Project: r.PathValue("project"), TaskID: r.PathValue("task")}, LinkID: r.PathValue("link"),
		})
		if err != nil {
			return storage.TaskLink{}, err
		}
		return page.Items[0], nil
	})))
}

func registerUnavailableTaskLinkRoutes(m *http.ServeMux) {
	unavailable := func(w http.ResponseWriter, _ *http.Request) {
		writeFault(w, fault("STORAGE_UNAVAILABLE", "Cross-project task links are unavailable on this Hub storage engine."))
	}
	m.HandleFunc(createTaskLinkRoute, unavailable)
	m.HandleFunc(deleteTaskLinkRoute, unavailable)
	m.HandleFunc(listTaskLinksRoute, unavailable)
	m.HandleFunc(resolveTaskLinkRoute, unavailable)
	m.HandleFunc(taskLinkActivityRoute, unavailable)
}
