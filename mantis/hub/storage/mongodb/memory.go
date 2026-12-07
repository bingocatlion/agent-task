// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

// PutRuntimeMemory commits the protected revision, head, event, lease renewal and optional receipt.
func (s *Store) PutRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryWrite) (storage.RuntimeMemoryRecord, error) {
	var zero storage.RuntimeMemoryRecord
	if !validRuntimeMemoryRef(key, in.MemoryRef) || in.Version != 0 || len(in.Body) > maxRuntimeMemoryBytes ||
		(in.Body == "" && in.Scope != "file") || (in.ExpectedVersion != nil && *in.ExpectedVersion < 0) {
		return zero, fault("VALIDATION", "A logical memory key and content up to 256 KiB are required.")
	}
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return zero, fault("VALIDATION", "Supply a valid request ID.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryWrite)
	// A committed receipt can refer to a version that a later deletion retired.
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, _ bool) (storage.RuntimeMemoryRecord, error) {
		actor, project, err := s.fenceContentWriter(ctx, key, token)
		if err != nil {
			return zero, err
		}
		if err := checkMemoryScope(actor, in.MemoryRef); err != nil {
			return zero, err
		}
		task, err := s.checkMemoryTask(ctx, project, actor, in.MemoryRef, in.ClaimToken, 0)
		if err != nil {
			return zero, err
		}
		receipts := credentialReceipts{store: s, tenant: key.Tenant}
		return in.RecordRevision(ctx, receipts, actor.ID, actor.Owner,
			func(ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
				return s.readVisibleMemory(ctx, project.ID, ref)
			}, func() (storage.RuntimeMemoryRecord, error) {
				return s.writeMemoryVersion(ctx, project, actor, task, in)
			})
	}, "NOT_FOUND")
}

// writeMemoryVersion advances one logical head while holding the project fence.
func (s *Store) writeMemoryVersion(ctx context.Context, p projectState, actor storage.RuntimeActor, task taskDocument,
	in storage.RuntimeMemoryWrite) (storage.RuntimeMemoryRecord, error) {
	var out storage.RuntimeMemoryRecord
	head, err := s.readMemoryHead(ctx, memoryKey(p.ID, in.MemoryRef))
	if err != nil {
		return out, err
	}
	if in.ExpectedVersion != nil && *in.ExpectedVersion != head.Version {
		return out, fault("CONFLICT", "Memory version changed.")
	}
	if head.Retired > 0 && in.ExpectedVersion == nil {
		return out, fault("CONFLICT", "Supply the current version when writing a previously deleted memory.")
	}
	if err := s.usePlanContentKey(ctx, p.ID); err != nil {
		return out, err
	}
	if head.Version > head.Retired {
		out, err = s.readMemoryVersion(ctx, head, head.Version)
		if err != nil {
			return out, err
		}
	}
	changed := out.Version == 0 || out.Body != in.Body
	if changed {
		out, err = s.appendMemoryVersion(ctx, head, actor.ID, in.Body, p.LeaseClock)
		if err != nil {
			return out, err
		}
	}
	if in.Scope == "task" && !actor.Owner {
		if err := s.renewTask(ctx, &p, &task, actor.ID, storage.TaskHeartbeat{}); err != nil {
			return out, err
		}
	}
	if changed {
		err = s.appendLeaseEvent(ctx, &p, in.TaskID, actor.ID, "memory_saved", "")
	}
	return out, err
}

// validRuntimeMemoryRef requires coordinates compatible with the requested project and visibility scope.
func validRuntimeMemoryRef(key storage.ProjectKey, ref storage.MemoryRef) bool {
	if !validProjectKey(key) || ref.Project != key.Project || ref.Version < 0 ||
		!storage.ValidMemoryKey(ref.Key) || !storage.ValidTaskText(ref.Key) {
		return false
	}
	switch ref.Scope {
	case "project", "file":
		return ref.TaskID == "" && ref.Owner == ""
	case "task":
		return identifier.MatchString(ref.TaskID) && ref.Owner == ""
	case "agent":
		return ref.TaskID == "" && identifier.MatchString(ref.Owner)
	default:
		return false
	}
}

// checkMemoryScope enforces private memory and file backup ownership inside the transaction.
func checkMemoryScope(actor storage.RuntimeActor, ref storage.MemoryRef) error {
	if actor.Owner {
		return nil
	}
	if ref.Scope == "file" {
		return fault("FORBIDDEN", "Backup access requires the Owner.")
	}
	if ref.Scope == "agent" && ref.Owner != actor.ID {
		return fault("FORBIDDEN", "This memory belongs to a different Agent.")
	}
	return nil
}

// checkMemoryTask checks the live worker claim without renewing it on replay.
func (s *Store) checkMemoryTask(ctx context.Context, project projectState, actor storage.RuntimeActor, ref storage.MemoryRef,
	claim string, generation int64) (taskDocument, error) {
	if ref.Scope != "task" {
		return taskDocument{}, nil
	}
	if actor.Owner {
		return s.readClaimTask(ctx, project.ID, ref.TaskID)
	}
	task, err := s.loadHeldTask(ctx, project, ref.TaskID)
	if err == nil && !activeLease(task, actor.ID, claim, generation, project.LeaseClock) {
		err = leaseLost()
	}
	return task, err
}

// readVisibleMemory applies the authoritative tombstone before any encrypted body is fetched.
func (s *Store) readVisibleMemory(ctx context.Context, p projectID, ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
	head, err := s.readMemoryHead(ctx, memoryKey(p, ref))
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	version := ref.Version
	if version == 0 {
		version = head.Version
	}
	if version <= head.Retired || version > head.Version {
		return storage.RuntimeMemoryRecord{}, fault("NOT_FOUND", "Memory version not found.")
	}
	return s.readMemoryVersion(ctx, head, version)
}
