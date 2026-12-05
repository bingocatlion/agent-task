// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func OpenTenantsWithContentKeys(ctx context.Context, config Config, keys *storage.ContentKeyring) (*TenantStore, error) {
	if keys == nil || keys.ActiveID() == "" {
		return nil, errors.New("ScyllaDB knowledge storage requires a content keyring")
	}
	store, err := OpenTenants(ctx, config)
	if err != nil {
		return nil, err
	}
	store.contentKeys = keys
	return store, nil
}

func (s *TenantStore) requireKnowledgeKeys() error {
	if s.contentKeys == nil {
		return runtimeFault("VALIDATION", "Configure MANTIS_CONTENT_KEY_FILE to use ScyllaDB knowledge storage.")
	}
	return nil
}

type knowledgeReceipts struct{ tx *runtimeMutation }

func (r knowledgeReceipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	return record[storage.Receipt](ctx, r.tx.snapshot, claimReceiptKey(key))
}

func (r knowledgeReceipts) Save(_ context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	return r.tx.put(claimReceiptKey(key), receipt)
}

// A reconciliation can only consume a receipt from the observed root. A
// missing receipt stops the command before its apply callback can run.
type replayRuntimeReceipts struct{ knowledgeReceipts }

func (r replayRuntimeReceipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	prior, found, err := r.knowledgeReceipts.Find(ctx, key)
	if !found && err == nil {
		err = ErrCommitUnknown
	}
	return prior, found, err
}

func (replayRuntimeReceipts) Save(context.Context, storage.CommandKey, storage.Receipt) error {
	return ErrCommitUnknown
}

// runRuntimeReceiptCommand shares authorization and response decoding between a
// normal keyed write and reconciliation against a fresh pinned snapshot.
func runRuntimeReceiptCommand[T any](ctx context.Context, s *TenantStore, tenant, request string,
	plan func(*runtimeMutation, storage.ReceiptWriter) (T, error),
) (T, error) {
	out, err := runRuntimeMutation(ctx, s, tenant, func(tx *runtimeMutation) (T, error) {
		return plan(tx, knowledgeReceipts{tx: tx})
	})
	if request == "" || !errors.Is(err, ErrCommitUnknown) || ctx.Err() != nil {
		return out, err
	}
	var empty T
	view, readErr := s.OpenSnapshot(ctx, tenant)
	if readErr != nil {
		return empty, err
	}
	tx := &runtimeMutation{snapshot: view}
	replay, readErr := plan(tx, replayRuntimeReceipts{knowledgeReceipts{tx: tx}})
	view.finishSnapshotRead(ctx, &readErr)
	if readErr == nil {
		return replay, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(readErr, &fault) {
		return empty, readErr
	}
	return empty, err
}

func (tx *runtimeMutation) authorizeKnowledgeWrite(ctx context.Context, key storage.ProjectKey, bearer string) (heldTask, error) {
	var held heldTask
	var err error
	held.actor, held.expiry, err = runtimeActor(ctx, tx.snapshot, key.Project, bearer)
	if err != nil {
		return held, err
	}
	if !held.actor.Owner && (held.actor.Scope != "write" && held.actor.Scope != "admin") {
		return held, runtimeFault("FORBIDDEN", "Write permission is required.")
	}
	held.project, err = projectRecord(ctx, tx.snapshot, key.Project)
	if err != nil {
		return held, err
	}
	held.at, err = leaseTime(ctx, tx.snapshot)
	if err != nil {
		return held, err
	}
	if !held.actor.Owner {
		if !held.expiry.After(held.at.Add(leaseClockMargin)) {
			return held, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
		}
		tx.deadline = held.expiry.Add(-leaseClockMargin)
	}
	tx.fenceLeaseTime(held.at, held.expiry)
	return held, nil
}

func (tx *runtimeMutation) requireKnowledgeTask(ctx context.Context, held *heldTask, row storage.RuntimeTask, token string, generation int64) error {
	held.row = row
	if held.actor.Owner || row.ID == "" {
		return nil
	}
	if err := activeRuntimeLease(ctx, tx.snapshot, row, held.actor.ID, token, generation, held.at); err != nil {
		return err
	}
	tx.fenceHeldTask(*held, time.Time{})
	return nil
}

func (tx *runtimeMutation) renewKnowledgeTask(ctx context.Context, held *heldTask) error {
	if held.actor.Owner || held.row.ID == "" {
		return nil
	}
	renewTask(&held.row, held.at)
	if err := tx.putLeasedTask(held.row); err != nil {
		return err
	}
	return tx.observePresence(ctx, held.actor.ID, "", "", held.at)
}

func (tx *runtimeMutation) publishKnowledgeEvent(held *heldTask, kind string) error {
	if err := tx.event(&held.project, storage.RuntimeProjectEvent{
		TaskID: held.row.ID, Actor: held.actor.ID, Kind: kind, At: held.at,
	}); err != nil {
		return err
	}
	return tx.put("project/"+held.project.ID, held.project)
}
