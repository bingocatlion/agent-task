// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type taskResultReceipt struct {
	ID                    receiptID `bson:"_id"`
	Fingerprint           string    `bson:"fingerprint"`
	CredentialFingerprint string    `bson:"credential_fingerprint,omitempty"`
	Count                 int       `bson:"count"`
	Body                  []byte    `bson:"body"`
}

// projectCommandReceiptID maps the portable coordinates to MongoDB's compound receipt key.
func projectCommandReceiptID(p projectID, command storage.CommandKey) receiptID {
	return receiptID{Scope: p, Principal: command.Principal, Kind: command.Kind, Request: command.RequestID}
}

// readTaskResultReceipt returns the original response after the caller has checked current authority.
func readTaskResultReceipt[T any](ctx context.Context, s *Store, key receiptID, fingerprint string) (T, bool, error) {
	var row T
	prior, found, err := s.findTaskResultReceipt(ctx, key)
	if err != nil || !found {
		return row, found, err
	}
	if fingerprint != prior.Fingerprint {
		return row, true, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	err = json.Unmarshal(prior.Body, &row)
	return row, true, err
}

func (s *Store) findTaskResultReceipt(ctx context.Context, key receiptID) (taskResultReceipt, bool, error) {
	var prior taskResultReceipt
	err := s.db.Collection(receiptCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&prior)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return prior, false, nil
	}
	if err != nil {
		return prior, false, err
	}
	if err := validateTaskResultReceipt(prior, key); err != nil {
		return taskResultReceipt{}, false, err
	}
	return prior, true, nil
}

func validateTaskResultReceipt(prior taskResultReceipt, key receiptID) error {
	validFingerprint := storage.ValidSHA256(prior.Fingerprint)
	if key.Kind == storage.RegistrationClaimKind {
		validFingerprint = prior.Fingerprint == storage.RegistrationClaimReceiptFingerprint && storage.ValidSHA256(prior.CredentialFingerprint)
	}
	if prior.ID != key || prior.Count != 1 || len(prior.Body) == 0 || !validFingerprint ||
		(prior.CredentialFingerprint != "" && !storage.ValidSHA256(prior.CredentialFingerprint)) {
		return errors.New("MongoDB command receipt has invalid coordinates or body")
	}
	return nil
}

// saveTaskResultReceipt records the business view without the lease or Agent secret.
func saveTaskResultReceipt[T any](ctx context.Context, s *Store, key receiptID, fingerprint string, row T) error {
	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	_, err = s.db.Collection(receiptCollection).InsertOne(ctx, taskResultReceipt{ID: key, Fingerprint: fingerprint, Count: 1, Body: raw})
	return err
}
