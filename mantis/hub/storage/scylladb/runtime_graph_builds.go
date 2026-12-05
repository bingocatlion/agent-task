// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"crypto/rand"
	"slices"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

const (
	graphBuildFamily  = "graph-build"
	graphTargetFamily = "graph-target"
)

var _ storage.RuntimeGraphBuilds = (*TenantStore)(nil)

type runtimeGraphBuildRecord struct {
	storage.GraphBuild
	CreatedAt time.Time
}

type runtimeGraphTarget struct {
	Branch  string
	Desired string
	Current string `json:",omitempty"`
}

func graphRepositoryRef(ref storage.RuntimeRepositoryRef) storage.RepositoryRef {
	return storage.RepositoryRef{Project: ref.Project, RepositoryID: ref.RepositoryID}
}

func graphBuildKey(ref storage.RuntimeRepositoryRef, id string) string {
	return graphBuildFamily + "/" + ref.Project + "/" + ref.RepositoryID + "/" + id
}

func graphTargetKey(ref storage.RuntimeRepositoryRef, branch string) string {
	return graphTargetFamily + "/" + ref.Project + "/" + ref.RepositoryID + "/" + contentRef([]byte(branch))
}

func graphBranchHead(inventory storage.RuntimeBranchInventory, branch string) string {
	i, found := slices.BinarySearchFunc(inventory.Branches, branch,
		func(candidate storage.RepositoryBranch, name string) int { return cmp.Compare(candidate.Name, name) })
	if !found {
		return ""
	}
	return inventory.Branches[i].Commit
}

func validGraphProfile(profile codeindex.Profile) bool {
	return storage.ValidRuntimeIdentifier(profile.IndexerVersion) && storage.ValidSHA256(profile.IndexConfigSHA256)
}

// PrepareRuntimeGraph reserves the branch target at an observed commit and indexing profile.
func (s *TenantStore) PrepareRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.GraphBuildInput) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	if !validRuntimeRepositoryRef(ref) || in.RepositoryRef != graphRepositoryRef(ref) || !validGraphProfile(in.Profile) ||
		(in.Branch != "" && !storage.ValidRepositoryBranch(in.Branch)) ||
		(in.ExpectedCommit != "" && !storage.ValidRepositoryCommit(in.ExpectedCommit)) {
		return empty, runtimeFault("VALIDATION", "Supply a valid repository, branch, expected commit and indexing profile.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	id := "graphjob_" + rand.Text()
	out, err := runRuntimeReceiptCommand(ctx, s, ref.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.GraphBuild, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := requireRuntimeRepository(ctx, tx.snapshot, ref); err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func(input storage.GraphBuildInput) (storage.GraphBuild, error) {
			inventory, err := readRuntimeBranchInventory(ctx, tx.snapshot, ref)
			if err != nil {
				return empty, err
			}
			if input.Branch == "" {
				input.Branch = inventory.DefaultBranch
			}
			commit := graphBranchHead(inventory, input.Branch)
			if commit == "" {
				return empty, runtimeFault("NOT_FOUND", "The branch has no observed Git commit.")
			}
			if input.ExpectedCommit != "" && input.ExpectedCommit != commit {
				return empty, runtimeFault("VERSION_CONFLICT", "The branch head changed. Inspect the new commit before indexing.")
			}
			input.ExpectedCommit = ""
			return tx.prepareGraphTarget(ctx, ref, storage.GraphBuild{GraphBuildInput: input, ID: id, Commit: commit, State: "building"}, func(state string) error {
				if in.RequestID == "" {
					return nil
				}
				return tx.graphBuildEvent(&project, storage.GraphBuildPreparedEvent, state)
			})
		})
	})
	return out, reconcileRequestMutation(in.RequestID, err, "Inspect the current branch head and retry preparing its build.")
}

func (tx *runtimeMutation) prepareGraphTarget(ctx context.Context, ref storage.RuntimeRepositoryRef, build storage.GraphBuild, audit func(string) error) (storage.GraphBuild, error) {
	target, err := readGraphTargetRecord(ctx, tx.snapshot, ref, build.Branch)
	if err != nil {
		return storage.GraphBuild{}, err
	}
	current, err := graphTargetBuild(ctx, tx.snapshot, ref, target)
	if err != nil {
		return storage.GraphBuild{}, err
	}
	if current != nil && current.Commit == build.Commit && current.Profile == build.Profile && current.State != "failed" {
		if current.State == "ready" && target.Current != current.SnapshotID {
			snapshot, found, err := readRuntimeGraphSnapshot(ctx, tx.snapshot, ref, current.SnapshotID)
			if err != nil {
				return storage.GraphBuild{}, err
			}
			if !found || !slices.Contains(snapshot.Sources, build.Branch) {
				return storage.GraphBuild{}, ErrNodeIntegrity
			}
			target.Current = current.SnapshotID
			if err := tx.put(graphTargetKey(ref, build.Branch), target); err != nil {
				return storage.GraphBuild{}, err
			}
			return *current, audit(current.State)
		}
		return *current, nil
	}
	key := graphBuildKey(ref, build.ID)
	if _, found, err := tx.snapshot.Get(ctx, key); err != nil {
		return storage.GraphBuild{}, err
	} else if found {
		return storage.GraphBuild{}, runtimeFault("CONFLICT", "The graph build identifier is already in use.")
	}
	id := graphSnapshotID(ref, build.Commit, build.Profile)
	snapshot, found, err := readRuntimeGraphSnapshot(ctx, tx.snapshot, ref, id)
	if err != nil {
		return storage.GraphBuild{}, err
	}
	if found {
		build.State, build.SnapshotID, target.Current = "ready", snapshot.ID, snapshot.ID
		if i, associated := slices.BinarySearch(snapshot.Sources, build.Branch); !associated {
			snapshot.Sources = slices.Insert(snapshot.Sources, i, build.Branch)
			if err := tx.put(graphSnapshotKey(ref, id), snapshot); err != nil {
				return storage.GraphBuild{}, err
			}
		}
	}
	row := runtimeGraphBuildRecord{GraphBuild: build, CreatedAt: tx.snapshot.observedTime()}
	if err := tx.put(key, row); err != nil {
		return storage.GraphBuild{}, err
	}
	target.Branch, target.Desired = build.Branch, build.ID
	if err := tx.put(graphTargetKey(ref, build.Branch), target); err != nil {
		return storage.GraphBuild{}, err
	}
	return build, audit(build.State)
}

func requireOwnerGraphRepository(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, credential string) error {
	if _, err := ownerProject(ctx, snap, ref.ProjectKey, credential); err != nil {
		return err
	}
	return requireRuntimeRepository(ctx, snap, ref)
}

// ReadRuntimeGraphBuild gives the current Owner the state of an exact build.
func (s *TenantStore) ReadRuntimeGraphBuild(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string) (_ storage.GraphBuild, resultErr error) {
	if !validRuntimeRepositoryRef(ref) || !storage.ValidRuntimeIdentifier(id) {
		return storage.GraphBuild{}, runtimeFault("VALIDATION", "Supply a valid repository and graph build identifier.")
	}
	snap, actor, err := s.openRuntimeRepositoryRead(ctx, ref, credential)
	if err != nil {
		return storage.GraphBuild{}, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if !actor.Owner {
		return storage.GraphBuild{}, runtimeFault("FORBIDDEN", "Owner permission is required.")
	}
	if err := requireRuntimeRepository(ctx, snap, ref); err != nil {
		return storage.GraphBuild{}, err
	}
	row, err := readRuntimeGraphBuild(ctx, snap, ref, id)
	return row.GraphBuild, err
}

// FailRuntimeGraph records a failure against the inspected build, preserving any newer desired build.
func (s *TenantStore) FailRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string, in storage.GraphBuildFailure) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	if !validRuntimeRepositoryRef(ref) || !storage.ValidRuntimeIdentifier(id) || !validGraphFailure(in.Code) {
		return empty, runtimeFault("VALIDATION", "Supply a valid repository, graph build identifier and failure code.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeReceiptCommand(ctx, s, ref.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.GraphBuild, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := requireRuntimeRepository(ctx, tx.snapshot, ref); err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, graphRepositoryRef(ref), id, func() (storage.GraphBuild, error) {
			row, err := readRuntimeGraphBuild(ctx, tx.snapshot, ref, id)
			if err != nil || row.State != "building" {
				return row.GraphBuild, err
			}
			row.State, row.FailureCode = "failed", in.Code
			if err := tx.put(graphBuildKey(ref, id), row); err != nil {
				return empty, err
			}
			if in.RequestID != "" {
				err = tx.graphBuildEvent(&project, storage.GraphBuildFailedEvent, "failed")
			}
			return row.GraphBuild, err
		})
	})
	return out, reconcileRequestMutation(in.RequestID, err, "Read the identified graph build before reporting failure again.")
}

func (tx *runtimeMutation) graphBuildEvent(project *runtimeProject, kind, state string) error {
	if err := tx.event(project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: kind, Status: state, At: tx.snapshot.observedTime()}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, *project)
}

func readRuntimeGraphBuild(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, id string) (runtimeGraphBuildRecord, error) {
	row, found, err := record[runtimeGraphBuildRecord](ctx, snap, graphBuildKey(ref, id))
	if err != nil {
		return runtimeGraphBuildRecord{}, err
	}
	if !found {
		return runtimeGraphBuildRecord{}, runtimeFault("NOT_FOUND", "Graph build not found in this repository.")
	}
	if row.ID != id || !validStoredGraphBuild(ref, row) {
		return runtimeGraphBuildRecord{}, ErrNodeIntegrity
	}
	return row, nil
}

func validStoredGraphBuild(ref storage.RuntimeRepositoryRef, row runtimeGraphBuildRecord) bool {
	if row.RepositoryRef != graphRepositoryRef(ref) || !storage.ValidRuntimeIdentifier(row.ID) || row.CreatedAt.IsZero() ||
		row.ExpectedCommit != "" || !storage.ValidRepositoryBranch(row.Branch) || !storage.ValidRepositoryCommit(row.Commit) ||
		!validGraphProfile(row.Profile) {
		return false
	}
	if row.State == "ready" {
		return row.SnapshotID == graphSnapshotID(ref, row.Commit, row.Profile) && row.FailureCode == ""
	}
	return row.SnapshotID == "" && ((row.State == "building" && row.FailureCode == "") ||
		(row.State == "failed" && validGraphFailure(row.FailureCode)))
}

func validGraphFailure(code string) bool {
	return code == "indexer_failed" || code == "invalid_artifact"
}

func readGraphTargetRecord(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, branch string) (runtimeGraphTarget, error) {
	target, found, err := record[runtimeGraphTarget](ctx, snap, graphTargetKey(ref, branch))
	if err != nil || !found {
		return runtimeGraphTarget{}, err
	}
	if target.Branch != branch || !storage.ValidRuntimeIdentifier(target.Desired) ||
		(target.Current != "" && !storage.ValidRuntimeIdentifier(target.Current)) {
		return runtimeGraphTarget{}, ErrNodeIntegrity
	}
	return target, nil
}

func graphTargetBuild(ctx context.Context, snap Snapshot, ref storage.RuntimeRepositoryRef, target runtimeGraphTarget) (*storage.GraphBuild, error) {
	if target.Desired == "" {
		return nil, nil
	}
	row, err := readRuntimeGraphBuild(ctx, snap, ref, target.Desired)
	if err != nil {
		return nil, err
	}
	if row.Branch != target.Branch {
		return nil, ErrNodeIntegrity
	}
	return &row.GraphBuild, nil
}
