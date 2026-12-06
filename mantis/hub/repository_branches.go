package hub

import (
	"context"
	"database/sql"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RepositoryRef = storage.RepositoryRef
type RepositoryBranch = storage.RepositoryBranch

type BranchObservation struct {
	RepositoryRef
	ExpectedVersion *int64             `json:"expected_version"`
	DefaultBranch   string             `json:"default_branch"`
	Branches        []RepositoryBranch `json:"branches"`
	RequestID       string             `json:"request_id,omitempty"`
}

type BranchInventory struct {
	RepositoryRef
	Version       int64              `json:"version"`
	DefaultBranch string             `json:"default_branch"`
	Branches      []RepositoryBranch `json:"branches"`
	ObservedAt    *time.Time         `json:"observed_at,omitempty"`
}

// ListRepositoryBranches returns the latest complete observation. Version zero
// indicates a repository that has yet to be observed.
func (s *Store) ListRepositoryBranches(ctx context.Context, actor Actor, ref RepositoryRef) (BranchInventory, error) {
	if _, err := s.GetRepository(ctx, actor, ref.Project, ref.RepositoryID); err != nil {
		return BranchInventory{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (BranchInventory, error) {
		access, err := s.readRefAccess(ctx, tx, actor, ref)
		if err != nil {
			return BranchInventory{}, err
		}
		inventory, err := readBranchInventory(ctx, tx, ref)
		if err != nil || !access.restricted {
			return inventory, err
		}
		inventory.Branches = slices.DeleteFunc(inventory.Branches, func(b RepositoryBranch) bool { return !access.allowsBranch(b.Name) })
		if !access.allowsBranch(inventory.DefaultBranch) {
			inventory.DefaultBranch = ""
		}
		return inventory, nil
	})
}

func readBranchInventory(ctx context.Context, tx *sql.Tx, ref RepositoryRef) (BranchInventory, error) {
	record, err := sqlite.ReadBranchInventory(ctx, tx, ref.RepositoryID)
	if err != nil {
		return BranchInventory{}, err
	}
	return BranchInventory{RepositoryRef: ref, Version: record.Version, DefaultBranch: record.DefaultBranch,
		Branches: record.Branches, ObservedAt: record.ObservedAt}, nil
}

// SyncRepositoryBranches publishes an observation captured by a trusted
// operator. The Hub itself neither accesses Git nor accepts Git credentials.
func (s *Store) SyncRepositoryBranches(ctx context.Context, actor Actor, in BranchObservation) (BranchInventory, error) {
	if err := ownerOnly(actor); err != nil {
		return BranchInventory{}, err
	}
	if _, err := s.GetRepository(ctx, actor, in.Project, in.RepositoryID); err != nil {
		return BranchInventory{}, err
	}
	command, err := in.command().Prepare(in.RepositoryID)
	if err != nil {
		return BranchInventory{}, err
	}
	key := command.ReceiptKey(in.Project)
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (BranchInventory, error) {
		saved, found, err := storage.FindBranchInventoryReceipt(ctx, receipts, key, in.RepositoryID, command.Fingerprint)
		if err != nil || found {
			return runtimeBranchInventory(in.RepositoryRef, saved), err
		}
		current, err := readBranchInventory(ctx, tx, in.RepositoryRef)
		if err != nil {
			return BranchInventory{}, err
		}
		if command.ExpectedVersion != current.Version {
			return BranchInventory{}, fault("VERSION_CONFLICT", "The inventory changed after collection began. Refresh and collect refs again.")
		}
		current.Version++
		at := s.now().UnixMilli()
		if err := sqlite.SaveBranchInventory(ctx, tx, in.RepositoryID, in.DefaultBranch, current.Version, command.BranchJSON, at); err != nil {
			return BranchInventory{}, err
		}
		current.DefaultBranch, current.Branches = in.DefaultBranch, command.Branches
		observed := time.UnixMilli(at).UTC()
		current.ObservedAt = &observed
		if key.RequestID != "" {
			saved := storage.RuntimeBranchInventory{Version: current.Version, DefaultBranch: current.DefaultBranch,
				Branches: current.Branches, ObservedAt: current.ObservedAt}
			if err := storage.SaveBranchInventoryReceipt(ctx, receipts, key, in.RepositoryID, command.Fingerprint, saved); err != nil {
				return BranchInventory{}, err
			}
			if err := event(ctx, tx, in.Project, "", actor.ID, "repository_branches_observed", "", at); err != nil {
				return BranchInventory{}, err
			}
		}
		return current, nil
	})
}

func (in BranchObservation) command() storage.BranchInventoryCommand {
	expected := int64(-1)
	if in.ExpectedVersion != nil {
		expected = *in.ExpectedVersion
	}
	return storage.BranchInventoryCommand{ExpectedVersion: expected, DefaultBranch: in.DefaultBranch, Branches: in.Branches, RequestID: in.RequestID}
}

func validBranchCommit(commit string) bool {
	return storage.ValidRepositoryCommit(commit)
}

func validBranchName(name string) bool {
	return storage.ValidRepositoryBranch(name)
}
