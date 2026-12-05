// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	memoryHeadCollection     = "memory_heads"
	memoryRevisionCollection = "memory_revisions"
	maxRuntimeMemoryBytes    = 256 * 1024
	memoryContentDomain      = "memory-revision/v1"
)

type memoryID struct {
	Project projectID `bson:",inline"`
	Scope   string    `bson:"scope"`
	Task    string    `bson:"task"`
	Owner   string    `bson:"owner"`
	Key     string    `bson:"key"`
}

type memoryRevisionID struct {
	Memory  memoryID `bson:",inline"`
	Version int      `bson:"version"`
}

type memoryHead struct {
	ID      memoryID  `bson:"_id"`
	Version int       `bson:"version"`
	Retired int       `bson:"retired"`
	Author  string    `bson:"author"`
	Updated time.Time `bson:"updated_at"`
}

type memoryRevision struct {
	ID      memoryRevisionID `bson:"_id"`
	Author  string           `bson:"author"`
	Created time.Time        `bson:"created_at"`
	Size    int              `bson:"size"`
	Content []byte           `bson:"content"`
}

// memoryKey binds a logical memory to the tenant, project and visibility scope.
func memoryKey(p projectID, ref storage.MemoryRef) memoryID {
	return memoryID{Project: p, Scope: ref.Scope, Task: ref.TaskID, Owner: ref.Owner, Key: ref.Key}
}

// ref reconstructs the portable memory coordinate for one revision.
func (id memoryID) ref(version int) storage.MemoryRef {
	return storage.MemoryRef{Project: id.Project.Project, Scope: id.Scope, TaskID: id.Task, Owner: id.Owner, Key: id.Key, Version: version}
}

// readMemoryHead loads the current version and its inclusive retirement boundary.
func (s *Store) readMemoryHead(ctx context.Context, id memoryID) (memoryHead, error) {
	head := memoryHead{ID: id}
	opts := options.FindOne().SetProjection(bson.D{{Key: "search", Value: 0}})
	err := s.db.Collection(memoryHeadCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}, opts).Decode(&head)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return head, nil
	}
	if err == nil && (head.ID != id || !head.valid()) {
		err = errors.New("MongoDB memory head has invalid coordinates or versions")
	}
	return head, err
}

// valid checks the state and required metadata of a persisted head.
func (h memoryHead) valid() bool {
	return h.Version > 0 && h.Retired >= 0 && h.Retired <= h.Version && identifier.MatchString(h.Author) && !h.Updated.IsZero()
}

// readMemoryVersion reads the exact revision under an already checked head.
func (s *Store) readMemoryVersion(ctx context.Context, head memoryHead, version int) (storage.RuntimeMemoryRecord, error) {
	row, err := s.loadMemoryRevision(ctx, head, version)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	return s.openMemoryVersion(ctx, row, make(map[string]bool))
}

// loadMemoryRevision resolves and checks the authenticated coordinate used by both catalog and exact reads.
func (s *Store) loadMemoryRevision(ctx context.Context, head memoryHead, version int) (memoryRevision, error) {
	id := memoryRevisionID{Memory: head.ID, Version: version}
	var row memoryRevision
	err := s.db.Collection(memoryRevisionCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, fault("NOT_FOUND", "Memory version not found.")
	}
	if err != nil {
		return row, err
	}
	if row.ID != id || (version == head.Version && row.Author != head.Author) {
		return row, errors.New("MongoDB memory revision does not match its head")
	}
	return row, nil
}

// memoryContentBinding authenticates the scope and exact revision together with the author and time.
func memoryContentBinding(id memoryRevisionID, author string, created time.Time) ([]byte, error) {
	key := id.Memory
	fields := []any{memoryContentDomain, key.Scope, key.Task, key.Owner, key.Key, id.Version, author, created.UnixMilli()}
	return json.Marshal(withKnowledgeCreationTime(fields, created))
}

// openMemoryVersion checks one registered key once per read, then authenticates and decodes the row.
func (s *Store) openMemoryVersion(ctx context.Context, row memoryRevision, verified map[string]bool) (storage.RuntimeMemoryRecord, error) {
	var out storage.RuntimeMemoryRecord
	if row.Size < 0 || row.Size > maxRuntimeMemoryBytes || len(row.Content) > row.Size+128 ||
		!identifier.MatchString(row.Author) || row.Created.IsZero() {
		return out, errors.New("MongoDB memory revision metadata is invalid")
	}
	if s.contentKeys == nil {
		return out, fault("VALIDATION", "MongoDB memory storage requires an explicit shared content keyring.")
	}
	keyID, err := storage.ContentEnvelopeKeyID(row.Content)
	if err != nil {
		return out, err
	}
	p := row.ID.Memory.Project
	if !verified[keyID] {
		if err := s.verifyProjectContentKey(ctx, planContentKeyCollection, planContentNamespace(p), p, keyID, false); err != nil {
			return out, err
		}
		verified[keyID] = true
	}
	binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
	if err != nil {
		return out, err
	}
	raw, err := s.contentKeys.Open(planContentNamespace(p), p.Project, binding, row.Content)
	if err != nil {
		return out, err
	}
	defer clear(raw)
	if len(raw) != row.Size {
		return out, errors.New("MongoDB memory body does not match its stored size")
	}
	return storage.RuntimeMemoryRecord{MemoryRef: row.ID.Memory.ref(row.ID.Version), Body: string(raw),
		Author: row.Author, Created: row.Created.UTC()}, nil
}

// appendMemoryVersion writes an immutable encrypted revision and advances its head in the caller's transaction.
func (s *Store) appendMemoryVersion(ctx context.Context, head memoryHead, author, body string, now time.Time) (storage.RuntimeMemoryRecord, error) {
	var out storage.RuntimeMemoryRecord
	if head.Version == math.MaxInt {
		return out, errors.New("MongoDB memory version is exhausted")
	}
	id := memoryRevisionID{Memory: head.ID, Version: head.Version + 1}
	binding, err := memoryContentBinding(id, author, now)
	if err != nil {
		return out, err
	}
	p := head.ID.Project
	sealed, err := s.contentKeys.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
	if err != nil {
		return out, err
	}
	row := memoryRevision{ID: id, Author: author, Created: now.UTC(), Size: len(body), Content: sealed}
	if _, err := s.db.Collection(memoryRevisionCollection).InsertOne(ctx, row); err != nil {
		return out, err
	}
	fields := bson.D{{Key: "version", Value: id.Version}, {Key: "retired", Value: head.Retired},
		{Key: "author", Value: author}, {Key: "updated_at", Value: row.Created}}
	if memorySearchable(head.ID.Scope) {
		key, err := s.memorySearchKey(p)
		if err != nil {
			return out, err
		}
		projection := key.project(body, id.Version)
		clear(key.Secret)
		fields = append(fields, bson.E{Key: "search", Value: projection})
	}
	_, err = s.db.Collection(memoryHeadCollection).UpdateByID(ctx, head.ID, bson.D{{Key: "$set", Value: fields}},
		options.UpdateOne().SetUpsert(true))
	return storage.RuntimeMemoryRecord{MemoryRef: head.ID.ref(id.Version), Body: body, Author: author, Created: row.Created}, err
}
