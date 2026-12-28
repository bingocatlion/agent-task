// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

const runFamilyTaskEventKind = 7

func familyEventKey(task string, sequence int64) string {
	return fmt.Sprintf("%s/%019d", task, sequence)
}

func validFamilyRunnerEvent(event domain.RunnerTaskEvent) bool {
	return event.Seq > 0 && event.Seq < domain.RunnerEventSequenceLimit && len(event.Type) <= 64 &&
		len(event.Data) <= 64<<10 && !event.Ts.IsZero()
}

func (r *RunnerTasksRepo) AppendFamilyTaskEvents(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim, events []domain.RunnerTaskEvent) (int, error) {
	if len(events) > 500 {
		return 0, runnertaskstore.ErrTaskConflict
	}
	for _, event := range events {
		if !validFamilyRunnerEvent(event) {
			return 0, runnertaskstore.ErrTaskConflict
		}
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return 0, err
	}
	accepted := 0
	for events := range slices.Chunk(events, 4) {
		if err := r.requireFamilyRunner(ctx, runner); err != nil {
			return accepted, err
		}
		count, err := r.family.runs.families.appendFamilyTaskEventBatch(ctx, access, events)
		accepted += count
		if err != nil {
			return accepted, err
		}
	}
	return accepted, nil
}

func (s runFamilyAuthority) appendFamilyTaskEventBatch(ctx context.Context, access runFamilyTaskAccess, events []domain.RunnerTaskEvent) (int, error) {
	candidate := access.Candidate
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, candidate.Root)
		if err != nil {
			return 0, familyTaskError(err)
		}
		if err := runFamilyLive(head, head.lease.Owner, candidate.Generation); err != nil {
			return 0, err
		}
		if _, err := s.familyTaskScope(ctx, head, candidate); err != nil {
			return 0, err
		}
		receipt, current, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return 0, err
		}
		if receipt.runFamilyTaskCandidate != candidate || receipt.Claim != access.Claim ||
			receipt.Status != domain.RunnerTaskRunning || receipt.ExpiresMS <= head.now.UnixMilli() {
			return 0, runnertaskstore.ErrLeaseLost
		}
		batch := s.batch(ctx)
		pending := make(map[string][]byte, len(events))
		for _, event := range events {
			key := familyEventKey(candidate.TaskID, event.Seq)
			event.Ts = event.Ts.UTC()
			body, err := json.Marshal(event)
			if err != nil {
				return 0, err
			}
			if previously, duplicate := pending[key]; duplicate {
				if !bytes.Equal(previously, body) {
					return 0, runnertaskstore.ErrTaskConflict
				}
				continue
			}
			stored, err := s.payload(ctx, head.root, runFamilyTaskEventKind, key)
			if err == nil {
				if !bytes.Equal(stored, body) {
					return 0, runnertaskstore.ErrTaskConflict
				}
				continue
			}
			if !errors.Is(err, gocql.ErrNotFound) {
				return 0, err
			}
			pending[key] = body
			s.insertPayload(batch, head.root, runFamilyTaskEventKind, key, body)
		}
		if len(pending) == 0 {
			return 0, nil
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return 0, err
		}
		s.guard(batch, head, op)
		batch.Query("UPDATE "+s.table+" SET payload=? WHERE root_id=? AND kind=? AND entry_id=? IF payload=?"+string(liveLease),
			current, head.root, runFamilyTaskKind, candidate.TaskID, current)
		applied, err := s.apply(batch)
		if err != nil {
			return 0, errors.Join(ErrRunCommitUnknown, err)
		}
		if applied {
			return len(pending), nil
		}
	}
	return 0, ErrRunCommitUnknown
}

// FamilyTaskEvents reads committed output in sequence order from its known
// family. Callers must scope the original Run before exposing this history.
func (r *RunnerTasksRepo) FamilyTaskEvents(ctx context.Context, offer runnertaskstore.FamilyOffer, after int64, limit int) ([]domain.RunnerTaskEvent, error) {
	if !r.FamilyTasksEnabled() || after < 0 || after >= domain.RunnerEventSequenceLimit || limit < 1 || limit > 500 {
		return nil, runnertaskstore.ErrTaskConflict
	}
	s := r.family.runs.families
	receipt, _, err := s.readFamilyTask(ctx, runFamilyTaskCandidate{Root: offer.RootID, TaskID: offer.TaskID})
	if err != nil {
		return nil, err
	}
	if receipt.Generation != offer.Generation || receipt.Generation < 1 {
		return nil, runnertaskstore.ErrTaskConflict
	}
	q := "SELECT entry_id,payload FROM " + s.table + " WHERE root_id=? AND kind=? AND entry_id>? AND entry_id<? LIMIT ?"
	iter := s.session.Query(q, offer.RootID, runFamilyTaskEventKind, familyEventKey(offer.TaskID, after),
		familyEventKey(offer.TaskID, math.MaxInt64), limit).WithContext(ctx).Consistency(gocql.LocalSerial).Iter()
	items := make([]domain.RunnerTaskEvent, 0, limit)
	var key string
	var body []byte
	for iter.Scan(&key, &body) {
		var event domain.RunnerTaskEvent
		if json.Unmarshal(body, &event) != nil || event.Seq <= after || key != familyEventKey(offer.TaskID, event.Seq) {
			return nil, errors.Join(runnertaskstore.ErrTaskConflict, iter.Close())
		}
		items = append(items, event)
		after = event.Seq
	}
	return items, iter.Close()
}
