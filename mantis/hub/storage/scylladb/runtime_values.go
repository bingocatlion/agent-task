// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"time"

	"mantis.local/mantis/hub/storage"
)

const runtimeCASAttempts = 4

type runtimeProject struct {
	storage.RuntimeProject
	Cursor              int64
	Plans, Repositories []string
	Agents              []string              // Nil distinguishes a project published before the Agent directory existed.
	MemoryCatalogReady  bool                  `json:",omitempty"`
	RuleVariables       *runtimeRuleVariables `json:",omitempty"`
	TaskEventPagesFrom  int64                 `json:",omitempty"`
}

type runtimeMutation struct {
	snapshot          Snapshot
	changes           []Mutation
	leaseUpdates      map[string]map[string]storage.RuntimeTask
	runnerDirectories map[string][]string
	deadline          time.Time
	checkPublication  func(context.Context) (time.Time, error)
}

func runtimeFault(code, message string) error {
	return &storage.TaskClaimError{Code: code, Message: message}
}

func validProject(key storage.ProjectKey) bool {
	return storage.ValidRuntimeIdentifier(key.Tenant) && storage.ValidRuntimeIdentifier(key.Project)
}

func record[T any](ctx context.Context, snap Snapshot, key string) (T, bool, error) {
	var value T
	body, found, err := snap.Get(ctx, key)
	if err != nil || !found {
		return value, found, err
	}
	if err := json.Unmarshal(body, &value); err != nil {
		return value, false, ErrNodeIntegrity
	}
	return value, true, nil
}

func (tx *runtimeMutation) put(key string, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	tx.changes = append(tx.changes, Mutation{Key: key, Value: body})
	return nil
}

func runRuntimeMutation[T any](ctx context.Context, s *TenantStore, tenant string, plan func(*runtimeMutation) (T, error)) (T, error) {
	return runRuntimeMutationWithStage(ctx, s, tenant, false, plan)
}

var nativeMutationQueue tenantOperationQueue

func runtimeMutationQueueKey(s *TenantStore, tenant string) (string, bool) {
	if db, native := s.db.(nativeTenantProtection); native {
		return db.protectionGroup() + "\x00" + tenant, true
	}
	return "", false
}

func runRuntimeMutationWithStage[T any](ctx context.Context, s *TenantStore, tenant string, reserveStage bool,
	plan func(*runtimeMutation) (T, error),
) (_ T, resultErr error) {
	var empty T
	setTaskCreationPhase(ctx, taskCreationAdmission)
	if queueKey, native := runtimeMutationQueueKey(s, tenant); native {
		// Sessions targeting the same backend share admission before reading the root.
		// Head CAS still orders publication across processes.
		leave, err := nativeMutationQueue.enter(ctx, queueKey)
		if err != nil {
			return empty, err
		}
		defer leave()
	}
	var staged map[string]struct{}
	if _, batchReads := s.db.(batchNodeReader); reserveStage && batchReads {
		staged = make(map[string]struct{})
	}
	var retained runtimeMutationPins
	if reserveStage {
		defer s.finishRetainedMutationPins(ctx, tenant, &retained, &resultErr)
	}
	for range runtimeCASAttempts {
		out, err := runtimeMutationAttempt(ctx, s, tenant, reserveStage, plan, staged, &retained)
		if errors.Is(err, ErrHeadChanged) && !errors.Is(err, ErrCommitUnknown) {
			continue
		}
		if err != nil {
			return empty, err
		}
		return out, nil
	}
	return empty, runtimeFault("CONFLICT", "The tenant changed while committing. Retry the command.")
}

func runtimeMutationAttempt[T any](ctx context.Context, s *TenantStore, tenant string, reserveStage bool,
	plan func(*runtimeMutation) (T, error), staged map[string]struct{}, retained *runtimeMutationPins,
) (_ T, resultErr error) {
	var empty T
	var snapshot Snapshot
	var stage TenantPin
	var err error
	setTaskCreationPhase(ctx, taskCreationPin)
	if reserveStage {
		snapshot, stage, err = s.openRuntimeMutationSnapshot(ctx, tenant, retained)
	} else {
		snapshot, err = s.OpenSnapshot(ctx, tenant)
	}
	if err != nil {
		return empty, err
	}
	committed, keepForRetry := false, false
	defer func() {
		setTaskCreationPhase(ctx, taskCreationCleanup)
		if keepForRetry {
			scope := snapshot.readScope
			scope.mu.Lock()
			scope.closed = true
			*retained = runtimeMutationPins{read: scope.pin, stage: stage}
			scope.mu.Unlock()
			return
		}
		var cleanupErr error
		snapshot.finishRuntimeMutationSnapshot(ctx, stage, errors.Is(resultErr, ErrCommitUnknown), &cleanupErr)
		if cleanupErr != nil && committed {
			cleanupErr = errors.Join(ErrCommitUnknown, cleanupErr)
		}
		if cleanupErr != nil {
			resultErr = errors.Join(resultErr, cleanupErr)
		}
	}()
	if err := snapshot.awaitPriorTaskStage(ctx); err != nil {
		keepForRetry = stage.ID != "" && retained != nil && ctx.Err() == nil && errors.Is(err, ErrHeadChanged)
		return empty, err
	}
	snapshot.verifiedNodes = make(map[string]treeNode)
	snapshot.verifiedStage = staged
	snapshot.useTaskPaths = ctx.Value(competingPublicationKey{}) != nil
	tx := runtimeMutation{snapshot: snapshot}
	setTaskCreationPhase(ctx, taskCreationPlan)
	out, err := plan(&tx)
	if err != nil {
		return empty, err
	}
	if err := tx.updateLeaseBuckets(ctx); err != nil {
		return empty, err
	}
	if len(tx.changes) == 0 {
		return out, nil
	}
	if _, err := snapshot.applyWithStage(ctx, tx.changes, tx.deadline, tx.checkPublication, stage); err != nil {
		keepForRetry = stage.ID != "" && retained != nil && ctx.Err() == nil && errors.Is(err, ErrHeadChanged) && !errors.Is(err, ErrCommitUnknown)
		return empty, err
	}
	committed = true
	return out, nil
}

func projectRecord(ctx context.Context, snap Snapshot, project string) (runtimeProject, error) {
	out, found, err := record[runtimeProject](ctx, snap, "project/"+project)
	if err == nil && !found {
		return out, runtimeFault("NOT_FOUND", "Project not found.")
	}
	if err == nil && (out.ID != project || out.Cursor < 0 || out.TaskEventPagesFrom < 0 || out.TaskEventPagesFrom > out.Cursor ||
		(out.UnblockOn != "done" && out.UnblockOn != "review")) {
		return runtimeProject{}, ErrNodeIntegrity
	}
	return out, err
}

func eventKey(project string, cursor int64) string {
	return "event/" + project + "/" + strconv.FormatInt(cursor, 10)
}

// storedRuntimeEvent adds a batch witness to the stored event without exposing it in project streams.
type storedRuntimeEvent struct {
	storage.RuntimeProjectEvent
	ExpiryBatch string `json:"expiry_batch,omitempty"`
}

// event appends a project event within the current mutation.
func (tx *runtimeMutation) event(project *runtimeProject, event storage.RuntimeProjectEvent) error {
	return tx.appendEvent(project, storedRuntimeEvent{RuntimeProjectEvent: event})
}

// appendEvent assigns the next cursor and stages the event for publication.
func (tx *runtimeMutation) appendEvent(project *runtimeProject, event storedRuntimeEvent) error {
	if err := project.advanceEventCursor(); err != nil {
		return err
	}
	event.Cursor = project.Cursor
	return tx.put(eventKey(project.ID, event.Cursor), event)
}

func (project *runtimeProject) advanceEventCursor() error {
	if project.Cursor == math.MaxInt64 {
		return errors.New("ScyllaDB project event cursor is exhausted")
	}
	project.Cursor++
	return nil
}
