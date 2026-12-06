package hub

import (
	"context"
	"database/sql"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type GraphBuildInput = storage.GraphBuildInput
type GraphBuild = storage.GraphBuild
type GraphSnapshot = storage.GraphSnapshot
type GraphStatusInput = storage.GraphStatusInput
type GraphStatus = storage.GraphStatus

func (s *Store) PrepareGraphBuild(ctx context.Context, actor Actor, in GraphBuildInput) (GraphBuild, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphBuild{}, err
	}
	if _, err := s.GetRepository(ctx, actor, in.Project, in.RepositoryID); err != nil {
		return GraphBuild{}, err
	}
	if err := validateGraphBuildInput(in); err != nil {
		return GraphBuild{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (GraphBuild, error) {
		keyed := in.RequestID != ""
		return in.Record(ctx, receipts, func(in GraphBuildInput) (GraphBuild, error) {
			inventory, err := readBranchInventory(ctx, tx, in.RepositoryRef)
			if err != nil {
				return GraphBuild{}, err
			}
			if in.Branch == "" {
				in.Branch = inventory.DefaultBranch
			}
			commit := observedBranchHead(inventory, in.Branch)
			if commit == "" {
				return GraphBuild{}, fault("NOT_FOUND", "The branch has no observed Git commit.")
			}
			if in.ExpectedCommit != "" && in.ExpectedCommit != commit {
				return GraphBuild{}, fault("VERSION_CONFLICT", "The branch head changed. Inspect the new commit before indexing.")
			}
			in.ExpectedCommit = ""
			current, _, err := sqlite.ReadGraphTarget(ctx, tx, in.RepositoryRef, in.Branch)
			if err != nil {
				return GraphBuild{}, err
			}
			if current != nil && current.Commit == commit && current.Profile == in.Profile && current.State != "failed" {
				return *current, nil
			}
			build := GraphBuild{GraphBuildInput: in, ID: randomID("graphjob_"), Commit: commit, State: "building"}
			now := s.now().UnixMilli()
			out, err := sqlite.StartGraphBuild(ctx, tx, build, now)
			if err == nil && keyed {
				err = event(ctx, tx, in.Project, "", actor.ID, storage.GraphBuildPreparedEvent, out.State, now)
			}
			return out, err
		})
	})
}

func validateGraphBuildInput(in GraphBuildInput) error {
	if !validID(in.IndexerVersion) || !validFingerprint(in.IndexConfigSHA256) ||
		in.IndexConfigSHA256 != strings.ToLower(in.IndexConfigSHA256) || (in.Branch != "" && !validBranchName(in.Branch)) {
		return fault("VALIDATION", "An indexer version, lowercase configuration SHA-256 and valid branch are required.")
	}
	return validateOptionalCommandRequestID(in.RequestID)
}

func observedBranchHead(inventory BranchInventory, name string) string {
	for _, branch := range inventory.Branches {
		if branch.Name == name {
			return branch.Commit
		}
	}
	return ""
}

func (s *Store) RepositoryGraphStatus(ctx context.Context, actor Actor, in GraphStatusInput) (GraphStatus, error) {
	if _, err := s.GetRepository(ctx, actor, in.Project, in.RepositoryID); err != nil {
		return GraphStatus{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (GraphStatus, error) {
		access, err := s.readRefAccess(ctx, tx, actor, in.RepositoryRef)
		if err != nil {
			return GraphStatus{}, err
		}
		return repositoryGraphStatus(ctx, tx, in, access)
	})
}

func repositoryGraphStatus(ctx context.Context, tx *sql.Tx, in GraphStatusInput, access refAccess) (GraphStatus, error) {
	inventory, err := readBranchInventory(ctx, tx, in.RepositoryRef)
	if err != nil {
		return GraphStatus{}, err
	}
	out := GraphStatus{RepositoryRef: in.RepositoryRef, Branch: in.Branch, InventoryVersion: inventory.Version}
	if out.Branch == "" {
		out.Branch = inventory.DefaultBranch
		if out.Branch == "" {
			out.State = "no_default"
			if inventory.Version == 0 {
				out.State = "unobserved"
			}
			return out, nil
		}
	}
	if !access.allowsBranch(out.Branch) {
		return GraphStatus{}, fault("FORBIDDEN", "This Agent does not have access to the requested Git ref.")
	}
	out.RemoteHead = observedBranchHead(inventory, out.Branch)
	if out.RemoteHead == "" {
		return GraphStatus{}, fault("NOT_FOUND", "Branch not found in the current inventory.")
	}
	out.State = "pending"
	build, current, err := sqlite.ReadGraphTarget(ctx, tx, in.RepositoryRef, out.Branch)
	if err != nil || build == nil {
		return out, err
	}
	if build.Commit == out.RemoteHead {
		out.State, out.FailureCode = build.State, build.FailureCode
	}
	if current != "" {
		view, err := sqlite.ReadGraphSnapshot(ctx, tx, in.RepositoryID, current)
		if err != nil {
			return GraphStatus{}, err
		}
		out.Snapshot = &view
		out.Stale = view.Commit != out.RemoteHead || view.Profile != build.Profile
	}
	return out, nil
}
