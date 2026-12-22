// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

const (
	RelatedTaskLink       = "related"
	CreateTaskLinkCommand = "create-task-link"
	DeleteTaskLinkCommand = "delete-task-link"
)

// TaskLinkRef addresses an original task in its authority project.
type TaskLinkRef struct {
	Project string `json:"project"`
	TaskID  string `json:"task_id"`
}

type TaskLinkEndpoints struct {
	Source TaskLinkRef `json:"source"`
	Target TaskLinkRef `json:"target"`
}

type TaskLinkReceipt struct {
	LinkID   string `json:"link_id"`
	Revision int    `json:"revision"`
}

type TaskLink struct {
	TaskLinkEndpoints
	TaskLinkReceipt
	Relation  string    `json:"relation"`
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
}

type TaskLinkPage struct {
	Items      []TaskLink `json:"items"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// TaskLinkQuery is the store-neutral continuation for the currently
// authorized view of a task or project.
type TaskLinkQuery struct {
	Anchor           TaskLinkRef
	LinkID, BeforeID string
	BeforeAt         int64
	Limit            int
}

type RuntimeTaskLinkWrite struct {
	TaskAccess
	Target                 TaskLinkRef
	PeerCredentialDigest   string
	RequestID, InputSHA256 string
	LinkID                 string
	ExpectedRevision       int
}

type RuntimeTaskLinkRead struct {
	TaskLinkQuery
	Tenant, Credential, PeerCredentialDigest string
}

type RuntimeTaskLinks interface {
	CreateRuntimeTaskLink(context.Context, RuntimeTaskLinkWrite) (TaskLinkReceipt, error)
	DeleteRuntimeTaskLink(context.Context, RuntimeTaskLinkWrite) (TaskLinkReceipt, error)
	ListRuntimeTaskLinks(context.Context, RuntimeTaskLinkRead) ([]TaskLink, error)
}

// TaskLinkReadIDs translates the current channel's permission policy into
// the exact endpoint filter. Nil denotes an unrestricted project credential.
func TaskLinkReadIDs(ctx context.Context, policy string) ([]string, error) {
	if policy == "" {
		return nil, nil
	}
	items, err := CredentialPermissions(policy)
	if err != nil {
		return nil, err
	}
	ids := []string{}
	channel := CredentialRequestChannel(ctx)
	for _, item := range items {
		if item.Resource == "task" && item.Action == CredentialTaskRead &&
			(item.Channel == channel || item.Channel == CredentialChannelBoth) {
			ids = append(ids, item.ResourceID)
		}
	}
	return ids, nil
}
