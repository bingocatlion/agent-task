// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

const memoryDeleteKind = "memory-delete"

// DeleteRuntimeMemory commits a scoped retirement boundary, event, lease renewal and receipt.
func (s *Store) DeleteRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	var zero storage.MemoryDeletion
	if !validRuntimeMemoryRef(key, in.MemoryRef) || in.Version != 0 || in.ExpectedVersion <= 0 ||
		in.LeaseGeneration < 0 || !identifier.MatchString(in.RequestID) || !storage.ValidSHA256(in.InputSHA256) {
		return zero, fault("VALIDATION", "Supply an expected current version and a valid request ID.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryDelete)
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.MemoryDeletion, error) {
		actor, p, err := s.fenceContentWriter(ctx, key, token)
		if err != nil {
			return zero, err
		}
		if err := checkMemoryScope(actor, in.MemoryRef); err != nil {
			return zero, err
		}
		receipt := receiptID{Scope: p.ID, Principal: actor.ID, Kind: memoryDeleteKind, Request: in.RequestID}
		out, found, err := readTaskResultReceipt[storage.MemoryDeletion](ctx, s, receipt, in.InputSHA256)
		if err != nil {
			return zero, err
		}
		if found {
			if out.MemoryRef != in.MemoryRef || out.ThroughVersion != in.ExpectedVersion || out.DeletedAt.IsZero() {
				return zero, errors.New("MongoDB memory deletion receipt has invalid coordinates")
			}
			return out, nil
		}
		if recoveryOnly {
			return zero, errMutationReceiptUnconfirmed
		}
		out, err = s.retireMemory(ctx, p, actor, in)
		if err != nil {
			return zero, err
		}
		return out, saveTaskResultReceipt(ctx, s, receipt, in.InputSHA256, out)
	})
}

// retireMemory hides all revisions through the checked head without rewriting immutable ciphertext.
func (s *Store) retireMemory(ctx context.Context, p projectState, actor storage.RuntimeActor, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	var out storage.MemoryDeletion
	head, err := s.readMemoryHead(ctx, memoryKey(p.ID, in.MemoryRef))
	if err != nil {
		return out, err
	}
	if head.Version <= head.Retired {
		return out, fault("NOT_FOUND", "Memory not found.")
	}
	if !actor.Owner && head.Author != actor.ID {
		return out, fault("FORBIDDEN", "Only the current author or Owner can delete this memory.")
	}
	if head.Version != in.ExpectedVersion {
		return out, fault("CONFLICT", "Memory version changed.")
	}
	task, err := s.checkMemoryTask(ctx, p, actor, in.MemoryRef, in.ClaimToken, in.LeaseGeneration)
	if err != nil {
		return out, err
	}
	if in.Scope == "task" && !actor.Owner {
		if err := s.renewTask(ctx, &p, &task, actor.ID, storage.TaskHeartbeat{}); err != nil {
			return out, err
		}
	}
	tombstone := bson.D{{Key: "retired", Value: head.Version}, {Key: "deleted_at", Value: p.LeaseClock}, {Key: "deleted_by", Value: actor.ID}}
	unset := bson.D{{Key: "search", Value: ""}}
	if remainder := timelineRemainder(p.LeaseClock); remainder != 0 {
		tombstone = append(tombstone, bson.E{Key: memoryDeletedSubmillisField, Value: remainder})
	} else {
		unset = append(unset, bson.E{Key: memoryDeletedSubmillisField, Value: ""})
	}
	update := bson.D{{Key: "$set", Value: tombstone}, {Key: "$unset", Value: unset}}
	res, err := s.db.Collection(memoryHeadCollection).UpdateByID(ctx, head.ID, update)
	if err != nil {
		return out, err
	}
	if res.MatchedCount != 1 {
		return out, errors.New("MongoDB fenced memory head is missing")
	}
	out = storage.MemoryDeletion{MemoryRef: in.MemoryRef, ThroughVersion: head.Version, DeletedAt: p.LeaseClock.UTC()}
	return out, s.appendLeaseEvent(ctx, &p, in.TaskID, actor.ID, "memory_deleted", "")
}
