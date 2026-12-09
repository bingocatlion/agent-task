// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type taskReceipt struct {
	Fingerprint, ContentDigest string
	Count                      int
	Single                     *storage.RuntimeTask `json:",omitempty"`
}

func taskRecordKey(project, id string) string { return "task/" + project + "/" + id }

func taskCreationReceiptKey(in storage.RuntimeTaskBatch, actor string) string {
	return "receipt/create-task/" + in.Project + "/" + actor + "/" + in.RequestID
}

// CreateRuntimeTasks commits tasks, dependencies, events and their original response together.
func (s *TenantStore) CreateRuntimeTasks(ctx context.Context, in storage.RuntimeTaskBatch) (result []storage.RuntimeTask, resultErr error) {
	if err := storage.ValidateRuntimeTaskBatch(in); err != nil {
		return nil, err
	}
	fingerprint, _, err := in.CreationReceiptFingerprint()
	if err != nil {
		return nil, err
	}
	inputDigest, err := in.CreationInputDigest()
	if err != nil {
		return nil, err
	}
	want := taskReceipt{Fingerprint: fingerprint, ContentDigest: inputDigest, Count: len(in.Drafts)}
	command := newTaskCreationCommand(in, want)
	var outcome taskCreationOutcome
	if _, native := s.db.(nativeTenantProtection); native && len(in.Drafts) <= maxGroupedTaskDrafts {
		outcome = s.enqueueTaskCreation(ctx, command)
	} else {
		outcome = s.executeTaskCreation(ctx, command)
	}
	rows, receiptKey, err := outcome.tasks, outcome.receiptKey, outcome.err
	if !errors.Is(err, ErrCommitUnknown) {
		return rows, err
	}
	// A lost CAS response may already have published. Re-read against current authority.
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	snapshot, readErr := s.OpenSnapshot(ctx, in.Tenant)
	if readErr != nil {
		return nil, unknown
	}
	defer func() {
		snapshot.finishSnapshotRead(ctx, &resultErr)
		if resultErr != nil && result != nil {
			result, resultErr = nil, errors.Join(unknown, resultErr)
		}
	}()
	actor, _, readErr := authorizeTaskCreation(ctx, snapshot, in)
	var fault *storage.TaskClaimError
	if readErr != nil {
		if errors.As(readErr, &fault) {
			return nil, readErr
		}
		return nil, unknown
	}
	if receiptKey != taskCreationReceiptKey(in, actor.ID) {
		return nil, unknown
	}
	rows, found, err := readTaskReceipt(ctx, snapshot, receiptKey, want)
	if err != nil {
		if errors.As(err, &fault) {
			return nil, err
		}
		return nil, unknown
	}
	if !found {
		return nil, unknown
	}
	return rows, nil
}

func authorizeTaskCreation(ctx context.Context, snapshot Snapshot, in storage.RuntimeTaskBatch) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := runtimeActor(ctx, snapshot, in.Project, in.Credential)
	if err != nil {
		return actor, expires, err
	}
	if !actor.Owner && ((actor.Scope != "write" && actor.Scope != "admin") || actor.Reviewer ||
		slices.ContainsFunc(in.Drafts, func(draft storage.RuntimeTaskDraft) bool { return draft.HumanOnly })) {
		return actor, expires, runtimeFault("FORBIDDEN", "Write permission is required for these tasks.")
	}
	return actor, expires, nil
}

func readTaskReceipt(ctx context.Context, snapshot Snapshot, key string, want taskReceipt) ([]storage.RuntimeTask, bool, error) {
	prior, found, err := record[taskReceipt](ctx, snapshot, key)
	if err != nil || !found {
		return nil, found, err
	}
	if prior.Fingerprint != want.Fingerprint || prior.ContentDigest != want.ContentDigest {
		return nil, false, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	if prior.Count != want.Count {
		return nil, false, ErrNodeIntegrity
	}
	if prior.Single != nil {
		if prior.Count != 1 || !storage.ValidRuntimeIdentifier(prior.Single.ID) {
			return nil, false, ErrNodeIntegrity
		}
		return []storage.RuntimeTask{*prior.Single}, true, nil
	}
	itemKeys := make([]string, prior.Count)
	for i := range itemKeys {
		itemKeys[i] = key + "/" + strconv.Itoa(i)
	}
	// A grouped write may find a receipt planned by an earlier member of
	// the same cohort. Those leaves are in the overlay, not the pinned root.
	_, pending := snapshot.pending[key]
	if _, batched := snapshot.store.db.(batchNodeReader); batched && !pending && len(itemKeys) > 1 {
		if snapshot.verifiedNodes == nil {
			snapshot.verifiedNodes = make(map[string]treeNode)
		}
		if snapshot.verifiedLeaves == nil {
			snapshot.verifiedLeaves = make(map[string][]byte)
		}
		if err := snapshot.prefetchKeys(ctx, itemKeys); err != nil {
			return nil, false, err
		}
	}
	items := make([]storage.RuntimeTask, prior.Count)
	for i, itemKey := range itemKeys {
		item, present, err := record[storage.RuntimeTask](ctx, snapshot, itemKey)
		if err != nil {
			return nil, false, err
		}
		if !present || item.ID == "" {
			return nil, false, ErrNodeIntegrity
		}
		items[i] = item
	}
	return items, true, nil
}

func (command taskCreationCommand) createBatch(ctx context.Context, tx *runtimeMutation, project runtimeProject, actor, receiptKey string) ([]storage.RuntimeTask, error) {
	in := command.input
	before := project
	if in.Change != "" {
		planKey := runtimePlanKey(in.Project, in.Change)
		plan, present, err := record[runtimePlan](ctx, tx.snapshot, planKey)
		if err != nil {
			return nil, err
		}
		if !present {
			return nil, runtimeFault("NOT_FOUND", "Change not found.")
		}
		plan.TaskCount += len(in.Drafts)
		if err := tx.put(planKey, plan); err != nil {
			return nil, err
		}
	}
	newTasks := make([]storage.RuntimeTask, len(in.Drafts))
	byRef := make(map[string]storage.RuntimeTask, len(newTasks))
	newIDs := make(map[string]bool, len(newTasks))
	for i, draft := range in.Drafts {
		id := command.ids[i]
		if _, exists, err := tx.snapshot.Get(ctx, taskRecordKey(in.Project, id)); err != nil {
			return nil, err
		} else if exists || newIDs[id] {
			return nil, runtimeFault("CONFLICT", "The new task identifier is already assigned.")
		}
		newIDs[id] = true
		newTasks[i] = storage.RuntimeTask{ID: id, Key: id, Project: in.Project, Change: in.Change, Title: draft.Title,
			Description: draft.Description, Source: "manual", Status: "todo", Version: 1, SyncStatus: "synced",
			Priority: draft.Priority, HumanOnly: draft.HumanOnly, Labels: draft.Labels}
		byRef[draft.Ref] = newTasks[i]
	}
	loaded := make(map[string]storage.RuntimeTask)
	at := tx.snapshot.observedTime()
	positions := make([]taskPosition, len(newTasks))
	events := make([]storage.RuntimeProjectEvent, len(newTasks))
	for i, draft := range in.Drafts {
		row := &newTasks[i]
		prerequisites := make(map[string]storage.RuntimeTask, len(draft.DependsOn)+len(draft.DependsRefs))
		for _, ref := range draft.DependsRefs {
			item := byRef[ref]
			prerequisites[item.ID] = item
		}
		for _, id := range draft.DependsOn {
			if _, exists := loaded[id]; !exists {
				item, err := loadTaskRecord(ctx, tx.snapshot, in.Project, id)
				if err != nil {
					return nil, err
				}
				loaded[id] = item
			}
			prerequisites[id] = loaded[id]
		}
		for _, item := range prerequisites {
			row.Dependencies = append(row.Dependencies, storage.RuntimeDependency{ID: item.ID, Change: item.Change, Key: item.Key, Title: item.Title,
				Status: item.Status, Satisfied: item.Status == "done" || (project.UnblockOn == "review" && item.Status == "review")})
		}
		slices.SortFunc(row.Dependencies, func(a, b storage.RuntimeDependency) int { return strings.Compare(a.ID, b.ID) })
		if err := tx.put(taskRecordKey(in.Project, row.ID), row); err != nil {
			return nil, err
		}
		if len(newTasks) > 1 {
			if err := tx.put(receiptKey+"/"+strconv.Itoa(i), row); err != nil {
				return nil, err
			}
		}
		if err := project.advanceEventCursor(); err != nil {
			return nil, err
		}
		events[i] = storage.RuntimeProjectEvent{Cursor: project.Cursor, TaskID: row.ID, Actor: actor, Kind: "task_created", Status: row.Status, At: at}
		positions[i] = taskPosition{TaskID: row.ID, Cursor: project.Cursor}
	}
	if err := tx.putTaskCreationEvents(ctx, &project, events); err != nil {
		return nil, err
	}
	if err := tx.appendToTaskDirectory(ctx, before, positions); err != nil {
		return nil, err
	}
	receipt := command.receipt
	if len(newTasks) == 1 {
		receipt.Single = &newTasks[0]
	}
	if err := tx.put(receiptKey, receipt); err != nil {
		return nil, err
	}
	if err := tx.put("project/"+project.ID, project); err != nil {
		return nil, err
	}
	return newTasks, nil
}

func loadTaskRecord(ctx context.Context, snapshot Snapshot, project, id string) (storage.RuntimeTask, error) {
	row, found, err := record[storage.RuntimeTask](ctx, snapshot, taskRecordKey(project, id))
	if err == nil && !found {
		return row, runtimeFault("NOT_FOUND", "Task not found in this project.")
	}
	if err == nil && (row.ID != id || row.Project != project ||
		(row.RunnerRequest != "" && (!storage.ValidRuntimeIdentifier(row.RunnerRequest) || row.Status != "doing" || row.RunnerRetry)) ||
		(row.RunnerRetry && row.Status != "blocked")) {
		return storage.RuntimeTask{}, ErrNodeIntegrity
	}
	return row, err
}

// ReadRuntimeTask authorizes one consistent snapshot and refreshes current prerequisite state.
func (s *TenantStore) ReadRuntimeTask(ctx context.Context, in storage.TaskAccess) (_ storage.RuntimeTask, resultErr error) {
	if !validProject(in.ProjectKey) || !storage.ValidRuntimeIdentifier(in.TaskID) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid project and task ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	snapshot, project, err := s.projectRead(ctx, in.ProjectKey, in.Credential)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	return readTaskWithDependencies(ctx, snapshot, project, in.TaskID)
}

func readTaskWithDependencies(ctx context.Context, snapshot Snapshot, project runtimeProject, task string) (storage.RuntimeTask, error) {
	row, err := loadTaskRecord(ctx, snapshot, project.ID, task)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	if err := refreshTaskDependencies(ctx, snapshot, project, &row); err != nil {
		return storage.RuntimeTask{}, err
	}
	return row, nil
}

func refreshTaskDependencies(ctx context.Context, snapshot Snapshot, project runtimeProject, row *storage.RuntimeTask) error {
	for i := range row.Dependencies {
		prerequisite, err := loadTaskRecord(ctx, snapshot, project.ID, row.Dependencies[i].ID)
		if err != nil {
			return err
		}
		row.Dependencies[i] = runtimeDependencySummary(project, prerequisite)
	}
	return nil
}

func runtimeDependencySummary(project runtimeProject, prerequisite storage.RuntimeTask) storage.RuntimeDependency {
	return storage.RuntimeDependency{ID: prerequisite.ID, Change: prerequisite.Change, Key: prerequisite.Key, Title: prerequisite.Title,
		Status: prerequisite.Status, Satisfied: prerequisite.Status == "done" || (project.UnblockOn == "review" && prerequisite.Status == "review")}
}

func (s *TenantStore) projectRead(ctx context.Context, key storage.ProjectKey, bearer string) (_ Snapshot, _ runtimeProject, resultErr error) {
	snapshot, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return Snapshot{}, runtimeProject{}, err
	}
	defer func() {
		if resultErr != nil {
			snapshot.finishSnapshotRead(ctx, &resultErr)
		}
	}()
	snapshot.verifiedNodes = make(map[string]treeNode)
	if _, _, err := runtimeActor(ctx, snapshot, key.Project, bearer); err != nil {
		return Snapshot{}, runtimeProject{}, err
	}
	project, err := projectRecord(ctx, snapshot, key.Project)
	return snapshot, project, err
}

// ReadRuntimeProjectEvents reads a bounded page from the same root as its authorization and cursor.
func (s *TenantStore) ReadRuntimeProjectEvents(ctx context.Context, key storage.ProjectKey, bearer string, after int64, checkCursor bool) (_ storage.RuntimeProjectEventPage, resultErr error) {
	if !validProject(key) || after < 0 {
		return storage.RuntimeProjectEventPage{}, runtimeFault("VALIDATION", "Supply a valid project and event cursor.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snapshot, project, err := s.projectRead(ctx, key, bearer)
	if err != nil {
		return storage.RuntimeProjectEventPage{}, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	if checkCursor && after > project.Cursor {
		return storage.RuntimeProjectEventPage{}, runtimeFault("CURSOR_RESET", "The event cursor is no longer in this project history. Read a fresh snapshot.")
	}
	page := storage.RuntimeProjectEventPage{Items: []storage.RuntimeProjectEvent{}, Next: after}
	count := min(max(project.Cursor-after, 0), int64(storage.ProjectEventPageSize))
	if count == 0 {
		return page, nil
	}
	items, err := readProjectEvents(ctx, snapshot, project, after, int(count))
	if err != nil {
		return storage.RuntimeProjectEventPage{}, err
	}
	page.Items = items
	page.Next += count
	return page, nil
}
