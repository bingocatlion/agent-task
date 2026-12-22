package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const (
	maxTaskBatch       = storage.MaxTaskBatch
	maxTaskLinks       = storage.MaxTaskLinks
	maxTaskLabels      = storage.MaxTaskLabels
	maxTaskTitle       = storage.MaxTaskTitle
	maxTaskDescription = storage.MaxTaskDescription
	maxTaskBatchBytes  = storage.MaxTaskBatchBytes
)

const (
	manualTaskSource   = "manual"
	openSpecTaskSource = "openspec"
)

// TaskDraft describes a manually created work item.
type TaskDraft struct {
	Title        string   `json:"title"`
	Description  string   `json:"description,omitempty"`
	Priority     int      `json:"priority,omitempty"`
	Labels       []string `json:"labels,omitempty"`
	HumanOnly    bool     `json:"human_only,omitempty"`
	DependsOn    []string `json:"depends_on,omitempty"`
	ParentTaskID string   `json:"parent_task_id,omitempty"`
}

// CreateTaskInput adds a standalone work item or attaches one to a plan.
type CreateTaskInput struct {
	Project   string `json:"project"`
	Change    string `json:"change,omitempty"`
	RequestID string `json:"request_id"`
	TaskDraft
}

// BatchTaskDraft allows prerequisites to refer to identifiers in the batch.
type BatchTaskDraft struct {
	Ref           string   `json:"ref"`
	DependsOnRefs []string `json:"depends_on_refs,omitempty"`
	ParentRef     string   `json:"parent_ref,omitempty"`
	TaskDraft
}

// CreateTasksInput atomically creates a set of linked work items.
type CreateTasksInput struct {
	Project   string           `json:"project"`
	Change    string           `json:"change,omitempty"`
	RequestID string           `json:"request_id"`
	Tasks     []BatchTaskDraft `json:"tasks"`
}

// CreatedTask links a client reference to the new task.
type CreatedTask struct {
	Ref  string `json:"ref"`
	Task Task   `json:"task"`
}

// CreateTasksResult records the original successful batch response.
type CreateTasksResult struct {
	Tasks []CreatedTask `json:"tasks"`
}

// TaskEditInput identifies the editable task revision a caller last read.
type TaskEditInput struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	ExpectedVersion int64  `json:"expected_version"`
	RequestID       string `json:"request_id,omitempty"`
}

// UpdateTaskInput is a partial update. Status and human-only flags need Owner
// permission because they affect who can execute the task.
type UpdateTaskInput struct {
	TaskEditInput
	Title       *string   `json:"title,omitempty"`
	Description *string   `json:"description,omitempty"`
	Priority    *int      `json:"priority,omitempty"`
	Labels      *[]string `json:"labels,omitempty"`
	Status      *string   `json:"status,omitempty"`
	HumanOnly   *bool     `json:"human_only,omitempty"`
}

// TaskDependencyInput adds or removes a prerequisite in the same project.
type TaskDependencyInput struct {
	TaskEditInput
	PrerequisiteID string `json:"prerequisite_id"`
}

// CreateTask uses the same validation and receipt semantics as the batch API.
func (s *Store) CreateTask(ctx context.Context, actor Actor, in CreateTaskInput) (Task, error) {
	result, err := s.CreateTasks(ctx, actor, CreateTasksInput{
		Project: in.Project, Change: in.Change, RequestID: in.RequestID,
		Tasks: []BatchTaskDraft{{Ref: "task", TaskDraft: in.TaskDraft}},
	})
	if err != nil {
		return Task{}, err
	}
	return result.Tasks[0].Task, nil
}

// CreateTasks commits the graph and success receipt together. A failed graph
// check rolls back all new tasks, links, and events.
func (s *Store) CreateTasks(ctx context.Context, actor Actor, in CreateTasksInput) (CreateTasksResult, error) {
	payload, err := taskBatchPayload(actor, in)
	if err != nil {
		return CreateTasksResult{}, err
	}
	hierarchy := requestsTaskHierarchy(in)
	if hierarchy && actor.credentialPolicy != "" {
		return CreateTasksResult{}, credentialPermissionDenied()
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "create-tasks", RequestID: in.RequestID}
	replay := func(tx *sql.Tx) (CreateTasksResult, bool, error) {
		return replayReturnedPostgresCreation(ctx, tx, actor.ID, in, payload)
	}
	return executeTaskCommandWithReplay(ctx, s, actor, key, payload, replay, func(tx *sql.Tx, now int64) (CreateTasksResult, error) {
		if _, err := s.documentScope(ctx, tx, DocumentScope{Project: in.Project, Change: in.Change}); err != nil {
			return CreateTasksResult{}, err
		}
		if hierarchy {
			available, err := sqlite.TaskHierarchyAvailable(ctx, tx)
			if err != nil {
				return CreateTasksResult{}, err
			}
			if !available {
				return CreateTasksResult{}, fault("STORAGE_UNAVAILABLE", "Task hierarchy requires SQLite migration 065.")
			}
		}
		return insertTaskBatch(ctx, tx, actor.ID, in, now)
	})
}

func runtimeTaskBatch(access storage.TaskAccess, in CreateTasksInput, payload []byte) storage.RuntimeTaskBatch {
	batch := storage.RuntimeTaskBatch{TaskAccess: access, RequestID: in.RequestID, Change: in.Change, InputSHA256: hash(string(payload)),
		Drafts: make([]storage.RuntimeTaskDraft, 0, len(in.Tasks))}
	for _, draft := range in.Tasks {
		deps := slices.Clone(draft.DependsOn)
		slices.Sort(deps)
		batch.Drafts = append(batch.Drafts, storage.RuntimeTaskDraft{Ref: draft.Ref, Title: draft.Title,
			Description: draft.Description, Priority: draft.Priority, HumanOnly: draft.HumanOnly,
			Labels: normalizeTaskLabels(draft.Labels), DependsOn: slices.Compact(deps), DependsRefs: draft.DependsOnRefs})
	}
	return batch
}

func taskBatchPayload(actor Actor, in CreateTasksInput) ([]byte, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if err := validateTaskBatch(actor, in); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	if len(payload) > maxTaskBatchBytes {
		return nil, fault("TOO_LARGE", "Task creation exceeds 4 MiB.")
	}
	return payload, nil
}

// validateTaskBatch checks bounds and client references before any write is attempted.
func validateTaskBatch(actor Actor, in CreateTasksInput) error {
	if !validID(in.RequestID) || (in.Change != "" && !validID(in.Change)) || len(in.Tasks) == 0 || len(in.Tasks) > maxTaskBatch {
		return fault("VALIDATION", "Supply a request ID, an optional change, and 1–500 tasks.")
	}
	refs := make(map[string]bool, len(in.Tasks))
	for _, draft := range in.Tasks {
		if !validID(draft.Ref) || refs[draft.Ref] || len(draft.DependsOn)+len(draft.DependsOnRefs) > maxTaskLinks ||
			!validTaskTitle(draft.Title) || len(draft.Description) > maxTaskDescription || !validTaskLabels(draft.Labels) {
			return fault("VALIDATION", "Invalid task title, labels, description or reference.")
		}
		if draft.HumanOnly && !actor.Owner {
			return fault("FORBIDDEN", "Only the Owner can create a human-only task.")
		}
		for _, id := range draft.DependsOn {
			if !validID(id) {
				return fault("VALIDATION", "Invalid prerequisite identifier.")
			}
		}
		refs[draft.Ref] = true
	}
	for _, draft := range in.Tasks {
		for _, ref := range draft.DependsOnRefs {
			if !refs[ref] {
				return fault("VALIDATION", "A prerequisite reference is missing from the batch.")
			}
		}
	}
	return validateTaskParents(in, refs)
}

// authorizeTaskWrite fences a previously authenticated Agent before a mutation.
func authorizeTaskWrite(ctx context.Context, tx *sql.Tx, actor Actor, now int64) error {
	if actor.Owner {
		return nil
	}
	return requireActive(ctx, tx, actor, now)
}

// insertTaskBatch stages IDs first, so subsequent and prior references work alike.
func insertTaskBatch(ctx context.Context, tx *sql.Tx, actor string, in CreateTasksInput, now int64) (CreateTasksResult, error) {
	position, err := sqlite.LastTaskPosition(ctx, tx, in.Project, in.Change)
	if err != nil {
		return CreateTasksResult{}, err
	}
	out := CreateTasksResult{Tasks: make([]CreatedTask, 0, len(in.Tasks))}
	ids := make(map[string]string, len(in.Tasks))
	for _, draft := range in.Tasks {
		position++
		id := randomID("t_")
		// The schema's existing natural key stays non-null, while source
		// identifies whether the task is eligible for checklist writeback.
		row := storage.RuntimeTask{ID: id, Project: in.Project, Change: in.Change, Key: id, Title: draft.Title,
			Status: "todo", Priority: draft.Priority, Version: 1, Source: manualTaskSource,
			Description: draft.Description, Labels: normalizeTaskLabels(draft.Labels), HumanOnly: draft.HumanOnly}
		if err := sqlite.InsertManualTask(ctx, tx, row, position); err != nil {
			return CreateTasksResult{}, err
		}
		ids[draft.Ref] = id
		out.Tasks = append(out.Tasks, CreatedTask{Ref: draft.Ref, Task: runtimeTask(row)})
	}
	for i, draft := range in.Tasks {
		id := ids[draft.Ref]
		parent := draft.ParentTaskID
		if draft.ParentRef != "" {
			parent = ids[draft.ParentRef]
		}
		if parent != "" {
			if err := setCreatedTaskParent(ctx, tx, &out.Tasks[i].Task, parent); err != nil {
				return CreateTasksResult{}, err
			}
		}
		prerequisites := slices.Clone(draft.DependsOn)
		for _, ref := range draft.DependsOnRefs {
			prerequisites = append(prerequisites, ids[ref])
		}
		for _, prerequisite := range prerequisites {
			if _, err := setManualDependency(ctx, tx, in.Project, id, prerequisite, true); err != nil {
				return CreateTasksResult{}, err
			}
		}
		if len(prerequisites) != 0 {
			dependencies, err := sqlite.ReadTaskDependencies(ctx, tx, in.Project, id)
			if err != nil {
				return CreateTasksResult{}, err
			}
			out.Tasks[i].Task.Dependencies = runtimeTaskDependencies(dependencies[id])
		}
		if err := event(ctx, tx, in.Project, id, actor, "task_created", "todo", now); err != nil {
			return CreateTasksResult{}, err
		}
	}
	return out, nil
}

// validTaskTitle caps stored task titles and rejects whitespace-only content.
func validTaskTitle(title string) bool {
	return strings.TrimSpace(title) != "" && len(title) <= maxTaskTitle
}

// validTaskLabels checks that labels are safe identifiers.
func validTaskLabels(labels []string) bool {
	if len(labels) > maxTaskLabels {
		return false
	}
	for _, label := range labels {
		if !validID(label) {
			return false
		}
	}
	return true
}

// normalizeTaskLabels makes ordering deterministic and removes duplicates.
func normalizeTaskLabels(labels []string) []string {
	result := append([]string{}, labels...)
	slices.Sort(result)
	return slices.Compact(result)
}
