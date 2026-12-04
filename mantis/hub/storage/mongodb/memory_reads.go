// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const maxMemoryHistory = 100

// ReadRuntimeMemory returns an authorized exact or latest visible revision.
func (s *Store) ReadRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
	var zero storage.RuntimeMemoryRecord
	if !validRuntimeMemoryRef(key, ref) {
		return zero, fault("VALIDATION", "A valid project, task or private memory address is required.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeMemoryRecord, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		if err := checkMemoryScope(actor, ref); err != nil {
			return zero, err
		}
		return s.readVisibleMemory(ctx, p.ID, ref)
	})
}

// ListRuntimeMemoryHistory streams scoped, visible revisions and returns up to 100 matches.
func (s *Store) ListRuntimeMemoryHistory(ctx context.Context, key storage.ProjectKey, token string, ref storage.MemoryRef, query string) ([]storage.RuntimeMemoryRecord, error) {
	if !validRuntimeMemoryRef(key, ref) {
		return nil, fault("VALIDATION", "A valid project, task or private memory address is required.")
	}
	ref.Version = 0
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	needle := strings.ToLower(query)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeMemoryRecord, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		if err := checkMemoryScope(actor, ref); err != nil {
			return nil, err
		}
		head, err := s.readMemoryHead(ctx, memoryKey(p.ID, ref))
		if err != nil {
			return nil, err
		}
		return s.readMemoryHistory(ctx, head, needle)
	})
}

// memoryScopeFilter constrains version scans to one logical key.
func memoryScopeFilter(id memoryID) bson.D {
	return append(projectTaskFilter(id.Project), bson.E{Key: "_id.scope", Value: id.Scope},
		bson.E{Key: "_id.task", Value: id.Task}, bson.E{Key: "_id.owner", Value: id.Owner}, bson.E{Key: "_id.key", Value: id.Key})
}

// readMemoryHistory enforces both the retired and latest boundaries before decryption.
func (s *Store) readMemoryHistory(ctx context.Context, head memoryHead, needle string) ([]storage.RuntimeMemoryRecord, error) {
	out := []storage.RuntimeMemoryRecord{}
	if head.Version <= head.Retired {
		return out, nil
	}
	filter := append(memoryScopeFilter(head.ID), bson.E{Key: "_id.version",
		Value: bson.D{{Key: "$gt", Value: head.Retired}, {Key: "$lte", Value: head.Version}}})
	opts := options.Find().SetSort(bson.D{{Key: "_id.version", Value: -1}}).SetBatchSize(maxMemoryHistory)
	if needle == "" {
		opts.SetLimit(maxMemoryHistory)
	}
	cursor, err := s.db.Collection(memoryRevisionCollection).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	keys := make(map[string]bool)
	previous := 0
	for len(out) < maxMemoryHistory && cursor.Next(ctx) {
		var row memoryRevision
		if err := cursor.Decode(&row); err != nil {
			return nil, err
		}
		version := row.ID.Version
		if row.ID.Memory != head.ID || version <= head.Retired || version > head.Version ||
			(previous != 0 && version >= previous) || (version == head.Version && row.Author != head.Author) {
			return nil, errors.New("MongoDB memory history has invalid scope or revision order")
		}
		previous = version
		record, err := s.openMemoryVersion(ctx, row, keys)
		if err != nil {
			return nil, err
		}
		if needle == "" || strings.Contains(strings.ToLower(record.Body), needle) {
			out = append(out, record)
		}
	}
	return out, cursor.Err()
}
