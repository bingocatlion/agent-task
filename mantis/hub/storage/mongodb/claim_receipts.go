// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type claimReceipt struct {
	ID          receiptID `bson:"_id"`
	Fingerprint string    `bson:"fingerprint"`
	Count       int       `bson:"count"`
	Credential  string    `bson:"credential_fingerprint"`
	Body        []byte    `bson:"body"`
}

// claimWithReceipt seals both successful claims and empty queue results.
func (s *Store) claimWithReceipt(ctx context.Context, cmd storage.TaskClaimCommand, project projectState,
	key storage.CommandKey, credential, fingerprint string, recoveryOnly bool) (*storage.TaskLease, error) {
	if key.RequestID == "" {
		return s.selectClaim(ctx, cmd, project, key.Principal)
	}
	id := receiptID{Scope: project.ID, Principal: key.Principal, Kind: key.Kind, Request: key.RequestID}
	cipher, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return nil, err
	}
	coordinates := storage.ClaimReceiptCoordinates(cmd.Tenant, key)
	var prior claimReceipt
	err = s.db.Collection(receiptCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&prior)
	if err == nil {
		if prior.Fingerprint != fingerprint {
			return nil, fault("CONFLICT", "Request ID was used for a different claim.")
		}
		if subtle.ConstantTimeCompare([]byte(prior.Credential), []byte(credential)) != 1 {
			return nil, fault("LEASE_LOST", "The credential used for the original claim is no longer active.")
		}
		raw, err := cipher.Open(nil, nil, prior.Body, coordinates)
		if err != nil {
			return nil, err
		}
		defer clear(raw)
		return s.replayTaskLease(ctx, project, key, raw)
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, err
	}
	if recoveryOnly {
		return nil, errMutationReceiptUnconfirmed
	}
	task, err := s.selectClaimTask(ctx, cmd, &project, key.Principal)
	if err != nil {
		return nil, err
	}
	var out *storage.TaskLease
	if task != nil {
		out, err = prepareTaskLease(task, project.LeaseClock, key.Principal, "")
		if err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	receipt := claimReceipt{ID: id, Fingerprint: fingerprint, Credential: credential, Body: cipher.Seal(nil, nil, raw, coordinates)}
	if out != nil {
		receipt.Count = 1
		if s.canBulkWriteProjectEvent(ctx) {
			return out, s.writeCombinedClaim(ctx, &project, *task, key.Principal, receipt)
		}
		if err := s.publishTaskLease(ctx, &project, *task, key.Principal); err != nil {
			return nil, err
		}
	}
	_, err = s.db.Collection(receiptCollection).InsertOne(ctx, receipt)
	return out, err
}

func (s *Store) writeCombinedClaim(ctx context.Context, project *projectState, task taskDocument, agent string, receipt claimReceipt) error {
	event, err := nextLeaseEvent(project, task.Value.ID, agent, "task_claimed", task.Value.Status, nil)
	if err != nil {
		return err
	}
	return s.writeProjectBulk(ctx, []string{taskCollection, projectCollection, eventCollection, receiptCollection}, bson.A{
		bulkUpdateByID(0, task.ID, leaseTaskUpdate(task)),
		bulkUpdateByID(1, project.ID, incrementProjectEventCursor()),
		bulkInsert(2, event),
		bulkInsert(3, receipt),
	}, 2, 2)
}

// replayTaskLease returns the original response only for the still-current lease.
func (s *Store) replayTaskLease(ctx context.Context, project projectState, key storage.CommandKey, raw []byte) (*storage.TaskLease, error) {
	var prior *storage.TaskLease
	if err := json.Unmarshal(raw, &prior); err != nil || prior == nil {
		return nil, err
	}
	row, err := s.loadHeldTask(ctx, project, prior.TaskID)
	if err != nil {
		return nil, err
	}
	if prior.AgentID != key.Principal || prior.LeaseGeneration <= 0 ||
		!activeLease(row, key.Principal, prior.Token, prior.LeaseGeneration, project.LeaseClock) {
		return nil, leaseLost()
	}
	return prior, nil
}

// leaseLost identifies a stale or no longer usable lease.
func leaseLost() error {
	return fault("LEASE_LOST", "This Agent no longer holds a valid lease.")
}
