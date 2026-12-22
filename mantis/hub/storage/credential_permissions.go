// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
)

const (
	CredentialTaskRead      = "read"
	CredentialTaskUpdate    = "update"
	CredentialTaskClaim     = "claim"
	CredentialTaskHeartbeat = "heartbeat"
	CredentialTaskNote      = "note"
	CredentialTaskAsk       = "question-ask"
	CredentialTaskAnswer    = "question-answer"
	CredentialTaskLink      = "link"
	CredentialTaskSnapshot  = "snapshot"
	CredentialTaskResume    = "resume"
	CredentialTaskRelease   = "release"
	CredentialTaskHandoff   = "handoff"
	CredentialTaskReview    = "review"
	CredentialDocumentRead  = "read"
	CredentialDocumentWrite = "write"
	CredentialMemoryRead    = "read"
	CredentialMemoryWrite   = "write"
	CredentialMemoryDelete  = "delete"
)

var documentCoordinate = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

// CredentialPermission grants one operation on a named object in the Token's project.
type CredentialPermission struct {
	Resource   string `json:"resource"`
	ResourceID string `json:"resource_id"`
	Action     string `json:"action"`
	Channel    string `json:"channel"`
}

// CredentialOperation records the requested object after the handler decodes its input.
type CredentialOperation struct {
	Project          string
	Resource         string
	ResourceID       string
	Action           string
	AdditionalAction string
	RevisionID       string
}

type credentialOperationKey struct{}

// WithCredentialOperation propagates the handler's operation to the transaction fence.
func WithCredentialOperation(ctx context.Context, operation CredentialOperation) context.Context {
	return context.WithValue(ctx, credentialOperationKey{}, operation)
}

// WithTaskCredentialOperation binds a task operation to its actual backend coordinates.
func WithTaskCredentialOperation(ctx context.Context, project, task, action string) context.Context {
	return WithCredentialOperation(ctx, CredentialOperation{Project: project, Resource: "task", ResourceID: task, Action: action})
}

// WithTaskHandoffOperation requires each explicitly requested side effect.
// A queue-wide follow-up has no concrete target and cannot use exact task grants.
func WithTaskHandoffOperation(ctx context.Context, project, task string, claimNext, checkpoint bool) context.Context {
	if claimNext {
		return WithCredentialOperation(ctx, CredentialOperation{})
	}
	op := CredentialOperation{Project: project, Resource: "task", ResourceID: task, Action: CredentialTaskHandoff}
	if checkpoint {
		op.AdditionalAction = CredentialTaskSnapshot
	}
	return WithCredentialOperation(ctx, op)
}

// WithDocumentCredentialOperation binds a logical document and, when supplied, its exact version.
func WithDocumentCredentialOperation(ctx context.Context, ref DocumentRef, action string) context.Context {
	if !documentCoordinate.MatchString(ref.Name) || (ref.Change != "" && !documentCoordinate.MatchString(ref.Change)) ||
		(ref.TaskID != "" && !documentCoordinate.MatchString(ref.TaskID)) || ref.Version < 0 {
		return WithCredentialOperation(ctx, CredentialOperation{})
	}
	resource := "project/" + ref.Name
	if ref.TaskID != "" {
		resource = "task/" + ref.TaskID + "/" + ref.Name
	} else if ref.Change != "" {
		resource = "change/" + ref.Change + "/" + ref.Name
	}
	op := CredentialOperation{Project: ref.Project, Resource: "document", ResourceID: resource, Action: action}
	if action == CredentialDocumentRead && ref.Version > 0 {
		op.RevisionID = resource + "/versions/" + strconv.Itoa(ref.Version)
	}
	return WithCredentialOperation(ctx, op)
}

// WithMemoryCredentialOperation binds a normalized key and optional read revision.
func WithMemoryCredentialOperation(ctx context.Context, ref MemoryRef, action string) context.Context {
	if !ValidMemoryKey(ref.Key) || ref.Version < 0 {
		return WithCredentialOperation(ctx, CredentialOperation{})
	}
	var resource string
	switch ref.Scope {
	case "project":
		resource = "project:" + ref.Key
	case "task":
		if documentCoordinate.MatchString(ref.TaskID) {
			resource = "task:" + ref.TaskID + ":" + ref.Key
		}
	case "agent":
		if documentCoordinate.MatchString(ref.Owner) {
			resource = "agent:" + ref.Owner + ":" + ref.Key
		}
	}
	if resource == "" {
		return WithCredentialOperation(ctx, CredentialOperation{})
	}
	op := CredentialOperation{Project: ref.Project, Resource: "memory", ResourceID: resource, Action: action}
	if action == CredentialMemoryRead && ref.Version > 0 {
		op.RevisionID = resource + ":version:" + strconv.Itoa(ref.Version)
	}
	return WithCredentialOperation(ctx, op)
}

// CredentialPermissions decodes the immutable policy saved with one credential generation.
func CredentialPermissions(policy string) ([]CredentialPermission, error) {
	if policy == "" {
		return nil, nil
	}
	var items []CredentialPermission
	err := json.Unmarshal([]byte(policy), &items)
	return items, err
}

// AllowsCredentialOperation checks both the project boundary and the exact operation.
func AllowsCredentialOperation(ctx context.Context, policy, project string) bool {
	if policy == "" {
		return true
	}
	op, ok := ctx.Value(credentialOperationKey{}).(CredentialOperation)
	if !ok || op.Action == "" || op.Project != project {
		return false
	}
	if op.Resource == "identity" && op.Action == "read" && op.ResourceID == "" {
		return true
	}
	items, err := CredentialPermissions(policy)
	if err != nil {
		return false
	}
	channel := CredentialRequestChannel(ctx)
	primary, additional := false, op.AdditionalAction == ""
	for _, item := range items {
		if item.Resource == op.Resource && (item.ResourceID == op.ResourceID || (op.RevisionID != "" && item.ResourceID == op.RevisionID)) &&
			(item.Channel == channel || item.Channel == CredentialChannelBoth) {
			primary = primary || item.Action == op.Action
			additional = additional || item.Action == op.AdditionalAction
		}
	}
	return primary && additional
}
