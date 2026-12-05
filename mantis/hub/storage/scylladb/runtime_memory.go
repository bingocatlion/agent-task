// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeMemories = (*TenantStore)(nil)

type runtimeMemoryHead struct {
	Version, Retired int
	Author           string
	Pruned           []memoryVersionRange `json:"-"`
}

type memoryVersionRange struct{ First, Last int }

type runtimeMemoryRevision struct {
	Ref      storage.MemoryRef
	Author   string
	Created  time.Time
	Size     int
	Envelope []byte
}

func memoryCoordinate(ref storage.MemoryRef) string {
	return ref.Project + "/" + ref.Scope + "/" + ref.TaskID + "/" + ref.Owner + "/" + ref.Key
}

func memoryHeadKey(ref storage.MemoryRef) string { return "memory-head/" + memoryCoordinate(ref) }

func memoryRevisionKey(ref storage.MemoryRef) string {
	return "memory-revision/" + memoryCoordinate(ref) + "/" + strconv.Itoa(ref.Version)
}

func validMemoryRef(key storage.ProjectKey, ref storage.MemoryRef) bool {
	if !validProject(key) || ref.Project != key.Project || !storage.ValidMemoryKey(ref.Key) || ref.Version < 0 {
		return false
	}
	switch ref.Scope {
	case "project", "file":
		return ref.TaskID == "" && ref.Owner == ""
	case "task":
		return storage.ValidRuntimeIdentifier(ref.TaskID) && ref.Owner == ""
	case "agent":
		return ref.TaskID == "" && storage.ValidRuntimeIdentifier(ref.Owner)
	default:
		return false
	}
}

func requireMemoryScope(actor storage.RuntimeActor, ref storage.MemoryRef) error {
	if !actor.Owner && ((ref.Scope == "agent" && ref.Owner != actor.ID) || ref.Scope == "file") {
		return runtimeFault("FORBIDDEN", "This memory scope is not available to the Agent.")
	}
	return nil
}

func (tx *runtimeMutation) requireMemoryTask(ctx context.Context, held *heldTask, ref storage.MemoryRef, token string, generation int64) error {
	if ref.TaskID == "" {
		return nil
	}
	task, err := loadTaskRecord(ctx, tx.snapshot, ref.Project, ref.TaskID)
	if err != nil {
		return err
	}
	return tx.requireKnowledgeTask(ctx, held, task, token, generation)
}

func readMemoryHead(ctx context.Context, view Snapshot, ref storage.MemoryRef) (runtimeMemoryHead, error) {
	head, found, err := record[runtimeMemoryHead](ctx, view, memoryHeadKey(ref))
	if err != nil || !found {
		return head, err
	}
	if ref.Scope == "file" {
		var present bool
		head.Pruned, present, err = record[[]memoryVersionRange](ctx, view, memoryFilePrunedKey(ref))
		if err != nil {
			return head, err
		}
		if present && len(head.Pruned) == 0 {
			return head, ErrNodeIntegrity
		}
	}
	if !validStoredMemoryHead(head) {
		return head, ErrNodeIntegrity
	}
	return head, nil
}

func validStoredMemoryHead(head runtimeMemoryHead) bool {
	if head.Version < 1 || head.Retired < 0 || head.Retired > head.Version || !storage.ValidRuntimeIdentifier(head.Author) {
		return false
	}
	for i, span := range head.Pruned {
		if span.First < 1 || span.First > span.Last || span.Last >= head.Version ||
			(head.Retired >= span.First && head.Retired <= span.Last) ||
			(i > 0 && head.Pruned[i-1].Last >= span.First-1) {
			return false
		}
	}
	return true
}

func (head runtimeMemoryHead) prunedRange(version int) *memoryVersionRange {
	i := sort.Search(len(head.Pruned), func(i int) bool { return head.Pruned[i].Last >= version })
	if i == len(head.Pruned) || head.Pruned[i].First > version {
		return nil
	}
	return &head.Pruned[i]
}

func (s *TenantStore) readMemoryRevision(ctx context.Context, view Snapshot, ref storage.MemoryRef, head runtimeMemoryHead) (storage.RuntimeMemoryRecord, error) {
	var empty storage.RuntimeMemoryRecord
	if ref.Version == 0 {
		ref.Version = head.Version
	}
	if ref.Version <= head.Retired || ref.Version > head.Version || head.prunedRange(ref.Version) != nil {
		return empty, runtimeFault("NOT_FOUND", "Memory version not found.")
	}
	row, err := loadMemoryRevision(ctx, view, ref, head)
	if err != nil {
		return empty, err
	}
	body, err := s.contentKeys.Open(view.tenant, ref.Project, []byte(memoryRevisionKey(ref)), row.Envelope)
	if err != nil {
		return empty, err
	}
	if len(body) != row.Size {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeMemoryRecord{MemoryRef: ref, Body: string(body), Author: row.Author, Created: row.Created}, nil
}

func loadMemoryRevision(ctx context.Context, view Snapshot, ref storage.MemoryRef, head runtimeMemoryHead) (runtimeMemoryRevision, error) {
	row, found, err := record[runtimeMemoryRevision](ctx, view, memoryRevisionKey(ref))
	if err == nil && (!found || !validStoredMemoryRevision(row, ref) || (ref.Version == head.Version && row.Author != head.Author)) {
		err = ErrNodeIntegrity
	}
	return row, err
}

func validStoredMemoryRevision(row runtimeMemoryRevision, ref storage.MemoryRef) bool {
	return row.Ref == ref && storage.ValidRuntimeIdentifier(row.Author) && !row.Created.IsZero() && row.Size >= 0 && row.Size <= 256*1024
}

func (s *TenantStore) PutRuntimeMemory(ctx context.Context, key storage.ProjectKey, bearer string, in storage.RuntimeMemoryWrite) (storage.RuntimeMemoryRecord, error) {
	var empty storage.RuntimeMemoryRecord
	if !validMemoryRef(key, in.MemoryRef) || in.Version != 0 || len(in.Body) > 256*1024 || (in.Body == "" && in.Scope != "file") ||
		!storage.ValidTaskText(in.Body) || (in.RequestID != "" && !storage.ValidRuntimeIdentifier(in.RequestID)) {
		return empty, runtimeFault("VALIDATION", "Supply a valid memory address and content up to 256 KiB.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryWrite)
	return runRuntimeReceiptCommand(ctx, s, key.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.RuntimeMemoryRecord, error) {
		held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
		if err != nil {
			return empty, err
		}
		if err := requireMemoryScope(held.actor, in.MemoryRef); err != nil {
			return empty, err
		}
		if err := s.requireKnowledgeKeys(); err != nil {
			return empty, err
		}
		if err := tx.requireMemoryTask(ctx, &held, in.MemoryRef, in.ClaimToken, 0); err != nil {
			return empty, err
		}
		head, err := readMemoryHead(ctx, tx.snapshot, in.MemoryRef)
		if err != nil {
			return empty, err
		}
		return in.RecordRevision(ctx, receipts, held.actor.ID, held.actor.Owner,
			func(ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
				return s.readMemoryRevision(ctx, tx.snapshot, ref, head)
			}, func() (storage.RuntimeMemoryRecord, error) {
				return s.appendMemoryRevision(ctx, tx, &held, in, head)
			})
	})
}

func (s *TenantStore) appendMemoryRevision(ctx context.Context, tx *runtimeMutation, held *heldTask, in storage.RuntimeMemoryWrite,
	head runtimeMemoryHead) (storage.RuntimeMemoryRecord, error) {
	var empty storage.RuntimeMemoryRecord
	if (in.ExpectedVersion != nil && *in.ExpectedVersion != head.Version) || (head.Retired > 0 && in.ExpectedVersion == nil) {
		return empty, runtimeFault("CONFLICT", "Supply the current memory version.")
	}
	if err := tx.renewKnowledgeTask(ctx, held); err != nil {
		return empty, err
	}
	ref := in.MemoryRef
	if head.Version > head.Retired {
		prior, err := s.readMemoryRevision(ctx, tx.snapshot, ref, head)
		if err != nil || prior.Body == in.Body {
			return prior, err
		}
	}
	if head.Version == math.MaxInt {
		return empty, ErrNodeIntegrity
	}
	ref.Version = head.Version + 1
	rowKey := memoryRevisionKey(ref)
	envelope, err := s.contentKeys.Seal(tx.snapshot.tenant, ref.Project, []byte(rowKey), []byte(in.Body))
	if err != nil {
		return empty, err
	}
	head.Version, head.Author = ref.Version, held.actor.ID
	if err := tx.put(memoryHeadKey(ref), head); err != nil {
		return empty, err
	}
	row := runtimeMemoryRevision{Ref: ref, Author: held.actor.ID, Created: held.at, Size: len(in.Body), Envelope: envelope}
	if err := tx.put(rowKey, row); err != nil {
		return empty, err
	}
	if err := tx.updateMemoryCatalog(ctx, &held.project, memoryCatalogEntry{Ref: ref, Created: row.Created}, false); err != nil {
		return empty, err
	}
	if err := s.publishMemorySearch(tx, ref, in.Body); err != nil {
		return empty, err
	}
	return storage.RuntimeMemoryRecord{MemoryRef: ref, Author: row.Author, Body: in.Body, Created: row.Created}, tx.publishKnowledgeEvent(held, "memory_saved")
}

func (s *TenantStore) openMemory(ctx context.Context, key storage.ProjectKey, bearer string, ref storage.MemoryRef) (_ Snapshot, resultErr error) {
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return Snapshot{}, err
	}
	defer func() {
		if resultErr != nil {
			view.finishSnapshotRead(ctx, &resultErr)
		}
	}()
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	actor, _, err := runtimeActor(ctx, view, key.Project, bearer)
	if err != nil {
		return Snapshot{}, err
	}
	if err := requireMemoryScope(actor, ref); err != nil {
		return Snapshot{}, err
	}
	if _, err := projectRecord(ctx, view, key.Project); err != nil {
		return Snapshot{}, err
	}
	return view, s.requireKnowledgeKeys()
}

func (s *TenantStore) ReadRuntimeMemory(ctx context.Context, key storage.ProjectKey, bearer string, ref storage.MemoryRef) (_ storage.RuntimeMemoryRecord, resultErr error) {
	var empty storage.RuntimeMemoryRecord
	if !validMemoryRef(key, ref) {
		return empty, runtimeFault("VALIDATION", "Supply a valid memory address.")
	}
	view, err := s.openMemory(ctx, key, bearer, ref)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	head, err := readMemoryHead(ctx, view, ref)
	if err != nil {
		return empty, err
	}
	return s.readMemoryRevision(ctx, view, ref, head)
}

func (s *TenantStore) ListRuntimeMemoryHistory(ctx context.Context, key storage.ProjectKey, bearer string, ref storage.MemoryRef, query string) (_ []storage.RuntimeMemoryRecord, resultErr error) {
	if !validMemoryRef(key, ref) {
		return nil, runtimeFault("VALIDATION", "Supply a valid memory address.")
	}
	ref.Version = 0
	view, err := s.openMemory(ctx, key, bearer, ref)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	head, err := readMemoryHead(ctx, view, ref)
	if err != nil {
		return nil, err
	}
	out := []storage.RuntimeMemoryRecord{}
	needle := strings.ToLower(query)
	for ref.Version = head.Version; ref.Version > head.Retired && len(out) < 100; ref.Version-- {
		if absent := head.prunedRange(ref.Version); absent != nil {
			ref.Version = absent.First
			continue
		}
		row, err := s.readMemoryRevision(ctx, view, ref, head)
		if err != nil {
			return nil, err
		}
		if strings.Contains(strings.ToLower(row.Body), needle) {
			out = append(out, row)
		}
	}
	return out, nil
}

func (s *TenantStore) DeleteRuntimeMemory(ctx context.Context, key storage.ProjectKey, bearer string, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	var empty storage.MemoryDeletion
	if !validMemoryRef(key, in.MemoryRef) || in.Version != 0 || in.ExpectedVersion < 1 || in.LeaseGeneration < 0 ||
		!storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.InputSHA256) {
		return empty, runtimeFault("VALIDATION", "Supply the current version and a valid request ID.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryDelete)
	return runRuntimeReceiptCommand(ctx, s, key.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.MemoryDeletion, error) {
		held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
		if err != nil {
			return empty, err
		}
		if err := requireMemoryScope(held.actor, in.MemoryRef); err != nil {
			return empty, err
		}
		command := storage.CommandKey{Project: key.Project, Principal: held.actor.ID, Kind: "memory-delete", RequestID: in.RequestID}
		prior, found, err := receipts.Find(ctx, command)
		if err != nil {
			return empty, err
		}
		if found {
			if prior.Fingerprint != in.InputSHA256 {
				return empty, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
			}
			var out storage.MemoryDeletion
			err := json.Unmarshal(prior.Body, &out)
			if err == nil && (out.MemoryRef != in.MemoryRef || out.ThroughVersion != in.ExpectedVersion) {
				err = ErrNodeIntegrity
			}
			return out, err
		}
		out, err := tx.deleteMemory(ctx, &held, in)
		if err != nil {
			return empty, err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return empty, err
		}
		return out, receipts.Save(ctx, command, storage.Receipt{Fingerprint: in.InputSHA256, Body: body})
	})
}

func (tx *runtimeMutation) deleteMemory(ctx context.Context, held *heldTask, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	var empty storage.MemoryDeletion
	head, err := readMemoryHead(ctx, tx.snapshot, in.MemoryRef)
	if err != nil {
		return empty, err
	}
	if head.Version <= head.Retired {
		return empty, runtimeFault("NOT_FOUND", "Memory not found.")
	}
	if !held.actor.Owner && head.Author != held.actor.ID {
		return empty, runtimeFault("FORBIDDEN", "Only the current author or Owner can delete this memory.")
	}
	if head.Version != in.ExpectedVersion {
		return empty, runtimeFault("CONFLICT", "Memory version changed.")
	}
	if err := tx.requireMemoryTask(ctx, held, in.MemoryRef, in.ClaimToken, in.LeaseGeneration); err != nil {
		return empty, err
	}
	head.Retired = head.Version
	if err := tx.put(memoryHeadKey(in.MemoryRef), head); err != nil {
		return empty, err
	}
	if err := tx.updateMemoryCatalog(ctx, &held.project, memoryCatalogEntry{Ref: in.MemoryRef}, true); err != nil {
		return empty, err
	}
	if searchableMemory(in.Scope) {
		tx.changes = append(tx.changes, Mutation{Key: memorySearchKey(in.MemoryRef), Delete: true})
	}
	return storage.MemoryDeletion{MemoryRef: in.MemoryRef, ThroughVersion: head.Version, DeletedAt: held.at}, tx.publishKnowledgeEvent(held, "memory_deleted")
}
