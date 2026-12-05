// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func (s *TenantStore) ListRuntimeRegistrations(ctx context.Context, key storage.ProjectKey, bearer string) (_ []storage.RuntimeRegistration, resultErr error) {
	if !validProject(key) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, bearer); err != nil {
		return nil, err
	}
	index, err := readRegistrationIndex(ctx, view, key.Project)
	if err != nil {
		return nil, err
	}
	ordered := index.inbox()
	keys := make([]string, 0, len(ordered))
	for _, entry := range ordered {
		keys = append(keys, runtimeRegistrationKey(entry.ID))
	}
	view.verifiedNodes = make(map[string]treeNode)
	if err := view.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	items := make([]storage.RuntimeRegistration, 0, len(ordered))
	for _, entry := range ordered {
		row, found, err := readRegistration(ctx, view, entry.ID)
		if err != nil {
			return nil, err
		}
		if !found || row.Project != key.Project || !registrationEntryMatches(entry, row) {
			return nil, ErrNodeIntegrity
		}
		items = append(items, row.RuntimeRegistration)
	}
	return items, nil
}

func registrationEntryMatches(entry registrationIndexEntry, row runtimeRegistration) bool {
	return entry.ID == row.ID && entry.State == row.State && entry.Created.Equal(row.Created) && entry.Expires.Equal(row.Expires)
}

func (s *TenantStore) DecideRuntimeRegistration(ctx context.Context, key storage.ProjectKey, bearer string,
	in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	var empty storage.RuntimeRegistration
	if !validProject(key) || !storage.ValidRuntimeIdentifier(in.ID) || !validRegistrationRequest(in.RequestID) ||
		(in.State != registrationApproved && in.State != registrationRejected) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project, registration, decision and request ID.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeRegistration, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, bearer)
		if err != nil {
			return empty, err
		}
		receiptKey := in.ReceiptKey(key.Project)
		fingerprint := contentRef(in.ReceiptPayload())
		if in.RequestID != "" {
			prior, found, err := receipts.Find(ctx, receiptKey)
			if err != nil {
				return empty, err
			}
			if found {
				if prior.Fingerprint != fingerprint {
					return empty, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
				}
				var decision storage.RuntimeRegistration
				if err := json.Unmarshal(prior.Body, &decision); err != nil || decision.ID != in.ID || decision.Project != key.Project {
					return empty, ErrNodeIntegrity
				}
				return decision, nil
			}
		}
		decision, err := tx.decideRegistration(ctx, &project, in)
		if err != nil || in.RequestID == "" {
			return decision, err
		}
		body, err := json.Marshal(decision)
		if err != nil {
			return empty, err
		}
		return decision, receipts.Save(ctx, receiptKey, storage.Receipt{Fingerprint: fingerprint, Body: body})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	if err != nil {
		return empty, enrollmentCommitError(in.RequestID, err)
	}
	if out.State == registrationExpired {
		return empty, unavailableRegistration()
	}
	return out, nil
}

func (tx *runtimeMutation) decideRegistration(ctx context.Context, project *runtimeProject, in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	var empty storage.RuntimeRegistration
	row, found, err := readRegistration(ctx, tx.snapshot, in.ID)
	if err != nil {
		return empty, err
	}
	if !found || row.Project != project.ID {
		return empty, runtimeFault("NOT_FOUND", "Registration not found.")
	}
	state := in.State
	if expirableRegistration(row.State) && !row.Expires.After(tx.snapshot.observedTime()) {
		state = registrationExpired
	} else if row.State != registrationPending {
		return empty, unavailableRegistration()
	} else {
		tx.deadline = row.Expires
	}
	if err := tx.transitionRegistration(ctx, project, &row, state); err != nil {
		return empty, err
	}
	return row.RuntimeRegistration, tx.put("project/"+project.ID, *project)
}

// ExpireRuntimeRegistrations closes one project's due batch in a single root update.
func (s *TenantStore) ExpireRuntimeRegistrations(ctx context.Context, tenant string) (int64, error) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return 0, runtimeFault("VALIDATION", "Supply a valid tenant.")
	}
	count, err := runRuntimeExpiryBatch(ctx, s, tenant, func(tx *runtimeMutation, batch *runtimeExpiryBatch) (int, error) {
		ids, err := readProjectDirectory(ctx, tx.snapshot)
		if err != nil {
			return 0, err
		}
		for _, id := range ids {
			index, err := readRegistrationIndex(ctx, tx.snapshot, id)
			if err != nil {
				return 0, err
			}
			last := len(index.Active) - 1
			if last >= 0 && !index.Active[last].Expires.After(tx.snapshot.observedTime()) {
				return tx.expireProjectRegistrations(ctx, id, index, batch)
			}
		}
		return 0, nil
	})
	return int64(count), err
}

func (tx *runtimeMutation) expireProjectRegistrations(ctx context.Context, projectID string, index runtimeRegistrationIndex,
	batch *runtimeExpiryBatch,
) (int, error) {
	project, err := projectRecord(ctx, tx.snapshot, projectID)
	if err != nil {
		return 0, err
	}
	now := tx.snapshot.observedTime()
	count := 0
	for count < storage.RegistrationPageSize && len(index.Active) > 0 {
		entry := index.Active[len(index.Active)-1]
		if entry.Expires.After(now) {
			break
		}
		row, found, err := readRegistration(ctx, tx.snapshot, entry.ID)
		if err != nil {
			return 0, err
		}
		if !found || row.Project != project.ID || !expirableRegistration(row.State) || !registrationEntryMatches(entry, row) {
			return 0, ErrNodeIntegrity
		}
		row.State, row.Updated = registrationExpired, now
		index.update(row.RuntimeRegistration)
		if err := tx.put(runtimeRegistrationKey(row.ID), row); err != nil {
			return 0, err
		}
		if err := batch.event(tx, &project, registrationEvent(row)); err != nil {
			return 0, err
		}
		count++
	}
	if count == 0 {
		return 0, nil
	}
	if err := tx.put(registrationIndexKey(project.ID), index); err != nil {
		return 0, err
	}
	return count, tx.put("project/"+project.ID, project)
}
