// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type archivedMemoryHead struct {
	Head      memoryHead `bson:",inline"`
	DeletedAt time.Time  `bson:"deleted_at,omitempty"`
	DeletedBy string     `bson:"deleted_by,omitempty"`
}

func (archive RuntimeArchive) MemoryVersionCount() int { return len(archive.memoryRevisions) }

func (rows *mongoArchiveRows) projectMemories(ctx context.Context, image *RuntimeArchive) error {
	image.memoryHeadCount = len(rows.memoryHeads)
	counts := make(map[memoryID]int)
	projects := make(map[projectID]bool)
	for _, archived := range rows.memoryHeads {
		head := archived.Head
		id := head.ID
		last, found := rows.memoryRevisions[memoryRevisionID{Memory: id, Version: head.Version}]
		if !rows.validArchiveMemory(id) || !head.valid() || !found || head.Author != last.Author || !head.Updated.Equal(last.Created) {
			return errors.New("MongoDB archive memory head has invalid coordinates or revision")
		}
		if head.Retired == 0 {
			if archived.DeletedBy != "" || !archived.DeletedAt.IsZero() {
				return errors.New("MongoDB archive memory has deletion metadata without a tombstone")
			}
			continue
		}
		_, found = rows.memoryRevisions[memoryRevisionID{Memory: id, Version: head.Retired}]
		if _, actor := rows.agents[agentID{Tenant: rows.tenant, Actor: archived.DeletedBy}]; !actor || !found ||
			archived.DeletedAt.IsZero() {
			return errors.New("MongoDB archive memory tombstone has invalid provenance")
		}
		image.memoryTombstones = append(image.memoryTombstones, archived)
	}
	for id, row := range rows.memoryRevisions {
		if err := ctx.Err(); err != nil {
			return err
		}
		head, found := rows.memoryHeads[id.Memory]
		p := id.Memory.Project
		keyID, err := storage.ContentEnvelopeKeyID(row.Content)
		key, registered := rows.planKeys[contentKeyID{Project: p, KeyID: keyID}]
		_, author := rows.agents[agentID{Tenant: rows.tenant, Actor: row.Author}]
		if !found || !author || id.Version < 1 || id.Version > head.Head.Version || row.Created.IsZero() ||
			row.Size < 0 || row.Size > maxRuntimeMemoryBytes || row.Size == 0 && id.Memory.Scope != "file" || len(row.Content) > row.Size+128 ||
			err != nil || !registered || len(key.Tag) != sha256.Size {
			return errors.New("MongoDB archive memory revision has invalid coordinates, metadata or key registration")
		}
		counts[id.Memory]++
		projects[p] = true
		image.memoryRevisions = append(image.memoryRevisions, row)
	}
	for id, head := range rows.memoryHeads {
		// File retention can remove historical revisions while preserving the head and deletion boundary.
		if id.Scope != "file" && counts[id] != head.Head.Version {
			return errors.New("MongoDB archive memory history has missing revisions")
		}
	}
	image.memoryKeys = make(map[contentKeyID]contentKeyDocument)
	for id, key := range rows.planKeys {
		if _, isDocumentKey := image.documentKeys[id]; projects[id.Project] && !isDocumentKey {
			image.memoryKeys[id] = key
			image.Unmapped[planContentKeyCollection]--
		}
	}
	if image.Unmapped[planContentKeyCollection] == 0 {
		delete(image.Unmapped, planContentKeyCollection)
	}
	slices.SortFunc(image.memoryRevisions, func(a, b memoryRevision) int {
		return cmp.Or(compareArchiveMemory(a.ID.Memory, b.ID.Memory), cmp.Compare(a.ID.Version, b.ID.Version))
	})
	return rows.projectMemoryReceipts(ctx, image)
}

func (rows *mongoArchiveRows) validArchiveMemory(id memoryID) bool {
	key := storage.ProjectKey{Tenant: rows.tenant, Project: id.Project.Project}
	if _, found := rows.projects[id.Project]; !found || !validRuntimeMemoryRef(key, id.ref(0)) {
		return false
	}
	if id.Task != "" {
		_, found := rows.tasks[taskID{Scope: id.Project, Task: id.Task}]
		return found
	}
	if id.Owner != "" {
		_, found := rows.agents[agentID{Tenant: rows.tenant, Actor: id.Owner}]
		return found
	}
	return true
}

func compareArchiveMemory(a, b memoryID) int {
	return cmp.Or(cmp.Compare(a.Project.Project, b.Project.Project), cmp.Compare(a.Scope, b.Scope),
		cmp.Compare(a.Task, b.Task), cmp.Compare(a.Owner, b.Owner), cmp.Compare(a.Key, b.Key))
}

func (rows *mongoArchiveRows) projectMemoryReceipts(ctx context.Context, image *RuntimeArchive) error {
	type versionStamp struct {
		Project projectID
		Version int
		Author  string
		Created int64
	}
	versions := make(map[versionStamp]bool, len(rows.memoryRevisions))
	for id, row := range rows.memoryRevisions {
		versions[versionStamp{id.Memory.Project, id.Version, row.Author, row.Created.UnixMilli()}] = true
	}
	for _, id := range slices.SortedFunc(maps.Keys(rows.memoryReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		prior := rows.memoryReceipts[id]
		_, project := rows.projects[id.Scope]
		_, principal := rows.agents[agentID{Tenant: rows.tenant, Actor: id.Principal}]
		if !project || !(principal || id.Principal == "@owner" && id.Kind == storage.MemoryWriteKind) ||
			!identifier.MatchString(id.Request) || !archiveDigest(prior.Fingerprint) || prior.Count != 1 || prior.CredentialFingerprint != "" {
			return errors.New("MongoDB archive memory receipt has invalid coordinates")
		}
		if id.Kind == memoryDeleteKind {
			if !rows.validMemoryDeleteReceipt(id, prior.Body) {
				return errors.New("MongoDB archive memory deletion receipt does not match its retirement boundary")
			}
		} else {
			var meta struct {
				Version int       `json:"version"`
				Author  string    `json:"author"`
				Created time.Time `json:"created_at"`
			}
			if err := json.Unmarshal(prior.Body, &meta); err != nil || meta.Created.IsZero() ||
				!versions[versionStamp{id.Scope, meta.Version, meta.Author, meta.Created.UnixMilli()}] {
				return errors.New("MongoDB archive memory write receipt has invalid revision metadata")
			}
		}
		image.memoryReceipts = append(image.memoryReceipts, storage.RuntimeArchiveReceipt{
			CommandKey: storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request},
			Receipt:    storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body},
		})
	}
	return nil
}

func (rows *mongoArchiveRows) validMemoryDeleteReceipt(id receiptID, body []byte) bool {
	var deletion storage.MemoryDeletion
	if json.Unmarshal(body, &deletion) != nil || deletion.Project != id.Scope.Project || deletion.Version != 0 ||
		deletion.ThroughVersion < 1 || deletion.DeletedAt.IsZero() {
		return false
	}
	key := memoryKey(id.Scope, deletion.MemoryRef)
	head, found := rows.memoryHeads[key]
	return found && deletion.ThroughVersion <= head.Head.Retired &&
		(deletion.ThroughVersion < head.Head.Retired || id.Principal == head.DeletedBy && deletion.DeletedAt.Equal(head.DeletedAt))
}

func (archive RuntimeArchive) memoryTables(keys *storage.ContentKeyring) []storage.CutoverTable {
	var versions, tombstones []func() ([]any, error)
	for _, row := range archive.memoryRevisions {
		versions = append(versions, func() ([]any, error) {
			id, p := row.ID.Memory, row.ID.Memory.Project
			binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
			if err != nil {
				return nil, err
			}
			body, err := keys.Open(planContentNamespace(p), p.Project, binding, row.Content)
			if err != nil {
				return nil, err
			}
			if len(body) != row.Size || !utf8.Valid(body) || bytes.IndexByte(body, 0) >= 0 {
				clear(body)
				return nil, errors.New("invalid MongoDB archive memory plaintext or size")
			}
			return []any{p.Tenant, p.Project, id.Scope, id.Task, id.Owner, id.Key, row.ID.Version, body, row.Size, row.Author, row.Created.UTC()}, nil
		})
	}
	for _, head := range archive.memoryTombstones {
		tombstones = append(tombstones, func() ([]any, error) {
			id, p := head.Head.ID, head.Head.ID.Project
			return []any{p.Tenant, p.Project, id.Scope, id.Task, id.Owner, id.Key, head.Head.Retired, head.DeletedBy, head.DeletedAt.UTC()}, nil
		})
	}
	entries := storage.CutoverTable{Name: "memory_entries", Relation: "memory_entries",
		Columns: strings.Fields("tenant_id project_id scope task_id owner_id memory_key version body body_size author created_at"),
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			if err := verifyArchiveKnowledgeKeys(ctx, keys, archive.documentKeys); err != nil {
				return nil, err
			}
			if err := verifyArchiveKnowledgeKeys(ctx, keys, archive.memoryKeys); err != nil {
				return nil, err
			}
			return &archiveMemoryRows{ctx: ctx, rows: versions}, nil
		}}
	tables := []storage.CutoverTable{entries}
	if len(tombstones) != 0 {
		tables = append(tables, storage.CutoverTable{Name: "memory_tombstones", Relation: "memory_tombstones",
			Columns: strings.Fields("tenant_id project_id scope task_id owner_id memory_key through_version deleted_by deleted_at"),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				return &archiveMemoryRows{ctx: ctx, rows: tombstones}, nil
			}})
	}
	return tables
}

type archiveMemoryRows struct {
	ctx  context.Context
	rows []func() ([]any, error)
	pos  int
}

func (r *archiveMemoryRows) Next() bool {
	if r.ctx.Err() != nil || r.pos == len(r.rows) {
		return false
	}
	r.pos++
	return true
}

func (r *archiveMemoryRows) Values() ([]any, error) { return r.rows[r.pos-1]() }
func (r *archiveMemoryRows) Err() error             { return r.ctx.Err() }
func (r *archiveMemoryRows) Close() error           { return nil }
