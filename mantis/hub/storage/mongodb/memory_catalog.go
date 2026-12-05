// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var memoryCatalogSort = bson.D{{Key: "updated_at", Value: -1}, {Key: "_id.task", Value: 1}, {Key: "_id.scope", Value: 1},
	{Key: "_id.owner", Value: 1}, {Key: "_id.key", Value: 1}}

// WalkRuntimeMemoryCatalog visits the latest visible revisions from one authorized snapshot.
// It does not replay visitor calls after a transaction error.
func (s *Store) WalkRuntimeMemoryCatalog(ctx context.Context, key storage.ProjectKey, token string, filter storage.MemoryCatalogFilter, visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	if visit == nil || !validMemoryCatalogFilter(key, filter) {
		return fault("VALIDATION", "Supply a valid project, memory catalog filter and visitor.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	session, err := s.db.Client().StartSession()
	if err != nil {
		return probeError(ctx, "Could not start the MongoDB memory catalog session")
	}
	defer session.EndSession(ctx)
	var visitorErr error
	err = mongo.WithSession(ctx, session, func(ctx context.Context) error {
		if err := session.StartTransaction(snapshotTransaction()); err != nil {
			return err
		}
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return err
		}
		if filter.IncludeFiles && !actor.Owner {
			return fault("FORBIDDEN", "Backup access requires the Owner.")
		}
		err = s.walkMemoryHeads(ctx, p.ID, actor, filter, func(row storage.RuntimeMemoryRecord) (bool, error) {
			more, err := visit(row)
			visitorErr = err
			return more, err
		})
		if err != nil {
			return err
		}
		return session.CommitTransaction(ctx)
	})
	if visitorErr != nil {
		return visitorErr
	}
	if err != nil {
		var domain *storage.TaskClaimError
		if errors.As(err, &domain) {
			return domain
		}
		return probeError(ctx, "MongoDB could not read the memory catalog")
	}
	return nil
}

// validMemoryCatalogFilter checks that all keys and cursor fields use their portable coordinates.
func validMemoryCatalogFilter(key storage.ProjectKey, f storage.MemoryCatalogFilter) bool {
	if !validProjectKey(key) || f.Limit < 0 ||
		(f.Scope != "" && f.Scope != "project" && f.Scope != "task" && f.Scope != "agent" && f.Scope != "file") ||
		(f.TaskID != "" && !identifier.MatchString(f.TaskID)) ||
		(f.Key != "" && (!storage.ValidMemoryKey(f.Key) || !storage.ValidTaskText(f.Key))) ||
		(f.KeyPrefix != "" && (!storage.ValidMemoryKey(strings.TrimSuffix(f.KeyPrefix, "/")) || !storage.ValidTaskText(f.KeyPrefix))) {
		return false
	}
	if f.After == nil {
		return true
	}
	a := f.After
	ref := storage.MemoryRef{Project: key.Project, Scope: a.Scope, TaskID: a.Task, Owner: a.Owner, Key: a.Key}
	return validRuntimeMemoryRef(key, ref)
}

// memoryVisibleFilter keeps soft-deleted heads outside catalog and projection work.
func memoryVisibleFilter() bson.E {
	return bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$version", "$retired"}}}}
}

// memoryHeadQuery orders latest versions by time and then by their portable memory coordinate.
func memoryHeadQuery(p projectID, actor storage.RuntimeActor, f storage.MemoryCatalogFilter) bson.D {
	query := append(projectTaskFilter(p), memoryVisibleFilter())
	var constraints bson.A
	for _, pair := range []bson.E{{Key: "_id.scope", Value: f.Scope}, {Key: "_id.task", Value: f.TaskID}, {Key: "_id.key", Value: f.Key}} {
		if pair.Value != "" {
			query = append(query, pair)
		}
	}
	if f.KeyPrefix != "" {
		constraints = append(constraints, bson.D{{Key: "_id.key", Value: bson.Regex{Pattern: "^" + regexp.QuoteMeta(f.KeyPrefix)}}})
	}
	if !f.IncludeFiles {
		constraints = append(constraints, bson.D{{Key: "_id.scope", Value: bson.D{{Key: "$ne", Value: "file"}}}})
	}
	if !actor.Owner {
		constraints = append(constraints, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id.scope", Value: bson.D{{Key: "$ne", Value: "agent"}}}}, bson.D{{Key: "_id.owner", Value: actor.ID}},
		}}})
	}
	if f.UpdatedAfter != nil {
		query = append(query, bson.E{Key: "updated_at", Value: bson.D{{Key: "$gt", Value: *f.UpdatedAfter}}})
	}
	if f.After != nil {
		constraints = append(constraints, memoryCatalogAfter(*f.After))
	}
	if len(constraints) > 0 {
		query = append(query, bson.E{Key: "$and", Value: constraints})
	}
	return query
}

// memoryCatalogAfter builds the strict lexicographic continuation from the last accepted row.
func memoryCatalogAfter(a storage.MemoryCatalogAnchor) bson.D {
	at := time.UnixMilli(a.Time).UTC()
	prior := bson.D{{Key: "updated_at", Value: at}}
	terms := bson.A{bson.D{{Key: "updated_at", Value: bson.D{{Key: "$lt", Value: at}}}}}
	for _, field := range []bson.E{{Key: "_id.task", Value: a.Task}, {Key: "_id.scope", Value: a.Scope},
		{Key: "_id.owner", Value: a.Owner}, {Key: "_id.key", Value: a.Key}} {
		greater := bson.E{Key: field.Key, Value: bson.D{{Key: "$gt", Value: field.Value}}}
		terms = append(terms, append(append(bson.D{}, prior...), greater))
		prior = append(prior, field)
	}
	return bson.D{{Key: "$or", Value: terms}}
}

// anchor compares cursor and result coordinates using the same order as the BSON query.
func (h memoryHead) anchor() storage.MemoryCatalogAnchor {
	return storage.MemoryCatalogAnchor{Time: h.Updated.UnixMilli(), Task: h.ID.Task, Scope: h.ID.Scope, Owner: h.ID.Owner, Key: h.ID.Key}
}

// compareMemoryAnchors compares descending time and ascending bytewise coordinates.
func compareMemoryAnchors(a, b storage.MemoryCatalogAnchor) int {
	return cmp.Or(cmp.Compare(b.Time, a.Time), strings.Compare(a.Task, b.Task), strings.Compare(a.Scope, b.Scope),
		strings.Compare(a.Owner, b.Owner), strings.Compare(a.Key, b.Key))
}

// checkCatalogHead prevents out-of-scope or unordered candidates from reaching payload reads.
func checkCatalogHead(key projectID, actor storage.RuntimeActor, f storage.MemoryCatalogFilter, head memoryHead, prior *storage.MemoryCatalogAnchor) error {
	id := head.ID
	ref := id.ref(head.Version)
	if id.Project != key || !validRuntimeMemoryRef(storage.ProjectKey{Tenant: key.Tenant, Project: key.Project}, ref) ||
		!head.valid() || head.Version <= head.Retired || (id.Scope == "file" && !f.IncludeFiles) ||
		(f.Scope != "" && id.Scope != f.Scope) || (f.TaskID != "" && id.Task != f.TaskID) ||
		(f.Key != "" && id.Key != f.Key) || !strings.HasPrefix(id.Key, f.KeyPrefix) ||
		(f.UpdatedAfter != nil && head.Updated.UnixMilli() <= f.UpdatedAfter.UnixMilli()) ||
		(prior != nil && compareMemoryAnchors(*prior, head.anchor()) >= 0) {
		return errors.New("MongoDB memory catalog has invalid scope or cursor ordering")
	}
	return checkMemoryScope(actor, ref)
}

// walkMemoryHeads retrieves an exact immutable revision for each accepted head and verifies plaintext matches.
func (s *Store) walkMemoryHeads(ctx context.Context, key projectID, actor storage.RuntimeActor, f storage.MemoryCatalogFilter,
	visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	query, err := s.withMemorySearchCandidates(memoryHeadQuery(key, actor, f), key, f)
	if err != nil {
		return err
	}
	opts := memoryHeadOptions()
	needle := strings.ToLower(f.SearchText)
	if needle == "" && f.Limit > 0 {
		opts.SetLimit(int64(f.Limit))
	}
	cursor, err := s.db.Collection(memoryHeadCollection).Find(ctx, query, opts)
	if err != nil {
		return err
	}
	defer func() { _ = cursor.Close(ctx) }()
	prior := f.After
	keys := make(map[string]bool)
	for sent := 0; (f.Limit == 0 || sent < f.Limit) && cursor.Next(ctx); {
		var head memoryHead
		if err := cursor.Decode(&head); err != nil {
			return err
		}
		if err := checkCatalogHead(key, actor, f, head, prior); err != nil {
			return err
		}
		position := head.anchor()
		prior = &position
		record, err := s.readCatalogMemory(ctx, head, keys)
		if err != nil {
			return err
		}
		if strings.Contains(strings.ToLower(record.Body), needle) {
			sent++
			more, err := visit(record)
			if err != nil || !more {
				return err
			}
		}
	}
	return cursor.Err()
}

// memoryHeadOptions fetches only catalog fields in the stable inverted-time ordering.
func memoryHeadOptions() *options.FindOptionsBuilder {
	return options.Find().SetSort(memoryCatalogSort).SetBatchSize(maxMemoryHistory).
		SetCollation(&options.Collation{Locale: "simple"}).SetProjection(bson.D{{Key: "search", Value: 0}})
}

// readCatalogMemory checks that the immutable revision supplies the head's exact cursor coordinates.
func (s *Store) readCatalogMemory(ctx context.Context, head memoryHead, keys map[string]bool) (storage.RuntimeMemoryRecord, error) {
	row, err := s.loadMemoryRevision(ctx, head, head.Version)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	// The shared catalog cursor orders results at millisecond granularity.
	if !head.Updated.Equal(row.Created.Truncate(time.Millisecond)) {
		return storage.RuntimeMemoryRecord{}, errors.New("MongoDB memory catalog time differs from its revision")
	}
	return s.openMemoryVersion(ctx, row, keys)
}
