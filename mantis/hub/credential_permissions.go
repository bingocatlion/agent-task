// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const credentialIssueBodyLimit = 48 << 10

const (
	readTaskPermission   = storage.CredentialTaskRead
	updateTaskPermission = storage.CredentialTaskUpdate
)

type credentialPermissionList []storage.CredentialPermission

// UnmarshalJSON rejects a present null and preserves unknown-field validation.
func (items *credentialPermissionList) UnmarshalJSON(raw []byte) error {
	var rules []storage.CredentialPermission
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&rules); err != nil || rules == nil {
		return fault("VALIDATION", "Credential permissions must be a nonempty array.")
	}
	*items = rules
	return nil
}

// encodeCredentialPolicy validates the explicit, immutable allowlist for a Token.
func encodeCredentialPolicy(items []storage.CredentialPermission, tokenChannel string) (string, error) {
	if items == nil {
		return "", nil
	}
	if len(items) == 0 || len(items) > 64 {
		return "", fault("VALIDATION", "Supply between 1 and 64 credential permissions.")
	}
	seen := make(map[storage.CredentialPermission]struct{}, len(items))
	for _, item := range items {
		if !validCredentialPermission(item) {
			return "", fault("VALIDATION", "Use a supported resource and operation with a concrete resource ID.")
		}
		if item.Channel == "" {
			return "", fault("VALIDATION", "Each permission requires an explicit channel.")
		}
		if _, err := credentialChannel(item.Channel); err != nil {
			return "", err
		}
		if tokenChannel != storage.CredentialChannelBoth && item.Channel != storage.CredentialChannelBoth && item.Channel != tokenChannel {
			return "", fault("VALIDATION", "The permission channel must be available on this credential.")
		}
		if _, duplicate := seen[item]; duplicate {
			return "", fault("VALIDATION", "Duplicate credential permission.")
		}
		seen[item] = struct{}{}
	}
	encoded, err := json.Marshal(items)
	return string(encoded), err
}

func validCredentialPermission(item storage.CredentialPermission) bool {
	switch item.Resource {
	case "task":
		return validID(item.ResourceID) && slices.Contains([]string{readTaskPermission, updateTaskPermission, storage.CredentialTaskClaim,
			storage.CredentialTaskHeartbeat, storage.CredentialTaskNote, storage.CredentialTaskAsk, storage.CredentialTaskAnswer,
			storage.CredentialTaskSnapshot, storage.CredentialTaskResume, storage.CredentialTaskLink,
			storage.CredentialTaskRelease, storage.CredentialTaskHandoff, storage.CredentialTaskReview}, item.Action)
	case "document":
		return validDocumentPermission(item)
	case "memory":
		return validMemoryPermission(item)
	default:
		return false
	}
}

func validMemoryPermission(item storage.CredentialPermission) bool {
	parts := strings.Split(item.ResourceID, ":")
	var indices int
	switch parts[0] {
	case "project":
		indices = 2
	case "task", "agent":
		indices = 3
		if len(parts) < indices || !validID(parts[1]) {
			return false
		}
	default:
		return false
	}
	if len(parts) < indices || !validMemoryKey(parts[indices-1]) {
		return false
	}
	if len(parts) == indices {
		return item.Action == storage.CredentialMemoryRead || item.Action == storage.CredentialMemoryWrite || item.Action == storage.CredentialMemoryDelete
	}
	if len(parts) != indices+2 || parts[indices] != "version" || item.Action != storage.CredentialMemoryRead {
		return false
	}
	return validCredentialVersion(parts[indices+1])
}

// validDocumentPermission accepts one canonical document address and optional positive version.
func validDocumentPermission(item storage.CredentialPermission) bool {
	parts := strings.Split(item.ResourceID, "/")
	var indices int
	switch parts[0] {
	case "project":
		indices = 2
	case "change", "task":
		indices = 3
	default:
		return false
	}
	if len(parts) < indices {
		return false
	}
	for _, value := range parts[1:indices] {
		if !validID(value) {
			return false
		}
	}
	if len(parts) == indices {
		return item.Action == storage.CredentialDocumentRead || item.Action == storage.CredentialDocumentWrite
	}
	if len(parts) != indices+2 || parts[indices] != "versions" || item.Action != storage.CredentialDocumentRead {
		return false
	}
	return validCredentialVersion(parts[indices+1])
}

func validCredentialVersion(raw string) bool {
	version, err := strconv.Atoi(raw)
	return err == nil && version > 0 && strconv.Itoa(version) == raw
}

func authorizeDocumentCredential(ctx context.Context, actor Actor, ref DocumentRef, action string) (context.Context, error) {
	ctx = storage.WithDocumentCredentialOperation(ctx, ref, action)
	if !storage.AllowsCredentialOperation(ctx, actor.credentialPolicy, actor.Project) {
		return ctx, credentialPermissionDenied()
	}
	return ctx, nil
}

func authorizeMemoryCredential(ctx context.Context, actor Actor, ref MemoryRef, action string) (context.Context, error) {
	ref, err := normalizeMemoryRef(actor, ref)
	if err != nil {
		return ctx, err
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, action)
	if !storage.AllowsCredentialOperation(ctx, actor.credentialPolicy, actor.Project) {
		return ctx, credentialPermissionDenied()
	}
	return ctx, nil
}

func credentialPermissionDenied() error {
	return fault("FORBIDDEN", "This credential is not allowed to perform the requested resource operation.")
}

// authorizeTaskCredential carries the exact task operation to the database transaction.
func authorizeTaskCredential(ctx context.Context, actor Actor, project, task, action string) (context.Context, error) {
	if actor.credentialPolicy == "" {
		return ctx, nil
	}
	ctx = storage.WithTaskCredentialOperation(ctx, project, task, action)
	if !storage.AllowsCredentialOperation(ctx, actor.credentialPolicy, actor.Project) {
		return ctx, credentialPermissionDenied()
	}
	return ctx, nil
}

func credentialIdentityContext(ctx context.Context, project string) context.Context {
	return storage.WithCredentialOperation(ctx, storage.CredentialOperation{Project: project, Resource: "identity", Action: "read"})
}

func canReadCredentialTask(ctx context.Context, actor Actor, project, task string) bool {
	return storage.AllowsCredentialOperation(storage.WithTaskCredentialOperation(ctx, project, task, readTaskPermission),
		actor.credentialPolicy, actor.Project)
}

// filterTaskCredential removes metadata about other tasks from exact-task responses.
func filterTaskCredential(actor Actor, result TaskDetail) TaskDetail {
	if actor.credentialPolicy != "" {
		result.Dependencies = nil
		result.Documents = nil
	}
	return result
}

// filterTaskOutcome preserves command coordinates without disclosing existing task contents.
func filterTaskOutcome(ctx context.Context, actor Actor, result TaskDetail) TaskDetail {
	if actor.credentialPolicy == "" {
		return result
	}
	if canReadCredentialTask(ctx, actor, result.Project, result.ID) {
		return filterTaskCredential(actor, result)
	}
	return TaskDetail{Task: Task{ID: result.ID, Project: result.Project, Status: result.Status,
		Version: result.Version, Attempt: result.Attempt, LeaseGeneration: result.LeaseGeneration,
		LeaseUntil: result.LeaseUntil, ClaimedBy: result.ClaimedBy, SubmissionRevision: result.SubmissionRevision}, Notes: []Note{}}
}

func readCredentialTask(fn func(context.Context, Actor, string, string) (TaskDetail, error)) http.HandlerFunc {
	return readResponse(func(ctx context.Context, actor Actor, r *http.Request) (TaskDetail, error) {
		project, task := r.PathValue("project"), r.PathValue("task")
		ctx, err := authorizeTaskCredential(ctx, actor, project, task, readTaskPermission)
		if err != nil {
			return TaskDetail{}, err
		}
		result, err := fn(ctx, actor, project, task)
		return filterTaskCredential(actor, result), err
	})
}

// credentialAction retains the normal decoding and response contracts for exact-target commands.
func credentialAction[In, Out any](name string, fn func(context.Context, Actor, In) (Out, error)) http.HandlerFunc {
	return readResponse(func(ctx context.Context, actor Actor, r *http.Request) (any, error) {
		var in In
		if err := decodeActionBody(r.Body, (4<<20)+1, &in); err != nil {
			return nil, err
		}
		if actor.credentialPolicy != "" {
			var err error
			ctx, err = authorizeCredentialTool(ctx, actor, name, in)
			if err != nil {
				return nil, err
			}
		}
		result, err := fn(ctx, actor, in)
		return filterCredentialOutcome(ctx, actor, in, result), err
	})
}

// filterCredentialOutcome exposes command coordinates while requiring read permission for task contents.
func filterCredentialOutcome(ctx context.Context, actor Actor, in, result any) any {
	if actor.credentialPolicy == "" {
		return result
	}
	switch out := result.(type) {
	case TaskDetail:
		out = filterTaskOutcome(ctx, actor, out)
		if edit, ok := in.(UpdateTaskInput); ok && edit.Title != nil && !canReadCredentialTask(ctx, actor, out.Project, out.ID) {
			out.Title = *edit.Title
		}
		return out
	case *Claim:
		if out != nil {
			return Claim{TaskDetail: filterTaskOutcome(ctx, actor, out.TaskDetail), Token: out.Token}
		}
	case Claim:
		out.TaskDetail = filterTaskOutcome(ctx, actor, out.TaskDetail)
		return out
	case heartbeatRuleResult:
		return heartbeatRuleResult{TaskDetail: filterTaskOutcome(ctx, actor, out.TaskDetail),
			taskRuleNotice: taskRuleNotice{RulesTarget: out.RulesTarget}}
	case HandoffResult:
		out.Task = filterTaskOutcome(ctx, actor, out.Task)
		out.Next = nil
		return out
	}
	return result
}
