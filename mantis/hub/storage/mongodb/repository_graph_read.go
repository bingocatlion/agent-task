// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeGraphCatalog = (*Store)(nil)

type graphRefAccess struct {
	restricted bool
	branches   []string
}

// RuntimeGraphStatus resolves the default or named branch, or an exact historical commit.
func (s *Store) RuntimeGraphStatus(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, branch, commit string) (storage.GraphStatus, error) {
	var empty storage.GraphStatus
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	if (branch != "" && commit != "") || (branch != "" && !storage.ValidRepositoryBranch(branch)) ||
		(commit != "" && !storage.ValidRepositoryCommit(commit)) {
		return empty, fault("VALIDATION", "Select a valid branch or a full Git commit ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.GraphStatus, error) {
		repo := runtimeRepositoryID(ref)
		access, err := s.graphReadAccess(ctx, ref, credential)
		if err != nil {
			return empty, err
		}
		if commit != "" {
			return s.commitGraphStatus(ctx, repo, access, commit)
		}
		return s.branchGraphStatus(ctx, repo, access, branch)
	})
}

func (s *Store) graphReadAccess(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (graphRefAccess, error) {
	actor, _, err := s.readAuthorizedProject(ctx, ref.ProjectKey, credential)
	if err != nil {
		return graphRefAccess{}, err
	}
	repo := runtimeRepositoryID(ref)
	if err := s.requireRuntimeRepository(ctx, repo); err != nil {
		return graphRefAccess{}, err
	}
	if actor.Owner {
		return graphRefAccess{}, nil
	}
	policy, err := s.readRepositoryRefPolicy(ctx, repo, actor.ID)
	return graphRefAccess{restricted: policy.Mode == "restricted", branches: policy.Grants[actor.ID]}, err
}

func (a graphRefAccess) allows(branch string) bool {
	return !a.restricted || slices.Contains(a.branches, branch)
}

func (s *Store) branchGraphStatus(ctx context.Context, repo repositoryID, access graphRefAccess, branch string) (storage.GraphStatus, error) {
	inventory, err := s.readRepositoryBranchInventory(ctx, repo)
	if err != nil {
		return storage.GraphStatus{}, err
	}
	if branch == "" {
		branch = inventory.DefaultBranch
	}
	out := storage.GraphStatus{RepositoryRef: publicRepositoryRef(repo), Branch: branch, InventoryVersion: inventory.Version}
	if branch == "" {
		out.State = "no_default"
		if inventory.Version == 0 {
			out.State = "unobserved"
		}
		return out, nil
	}
	if !access.allows(branch) {
		return storage.GraphStatus{}, graphRefDenied()
	}
	out.RemoteHead = graphBranchHead(inventory, branch)
	if out.RemoteHead == "" {
		return storage.GraphStatus{}, fault("NOT_FOUND", "Branch not found in the current inventory.")
	}
	out.State = "pending"
	target, err := s.readGraphTarget(ctx, graphTargetID{Repository: repo, Branch: branch})
	if err != nil || target.Desired == "" {
		return out, err
	}
	build, err := s.readGraphBuild(ctx, graphBuildID{Repository: repo, Build: target.Desired})
	if err != nil {
		return out, err
	}
	if build.Branch != branch {
		return storage.GraphStatus{}, errors.New("MongoDB graph target points to a different branch")
	}
	if build.Commit == out.RemoteHead {
		out.State, out.FailureCode = build.State, build.FailureCode
	}
	if target.Current != "" {
		snapshot, err := s.readGraphSnapshot(ctx, graphSnapshotID{Repository: repo, Snapshot: target.Current})
		if err != nil {
			return storage.GraphStatus{}, err
		}
		out.Snapshot = &snapshot.Value
		out.Stale = snapshot.Value.Commit != out.RemoteHead || snapshot.Value.Profile != build.Profile
	}
	return out, nil
}

// commitGraphStatus skips snapshots without an authorized source instead of revealing their existence.
func (s *Store) commitGraphStatus(ctx context.Context, repo repositoryID, access graphRefAccess, commit string) (storage.GraphStatus, error) {
	out := storage.GraphStatus{RepositoryRef: publicRepositoryRef(repo), State: "not_indexed"}
	if access.restricted && len(access.branches) == 0 {
		return out, nil
	}
	filter := append(graphRepositoryFilter(repo), bson.E{Key: "value.commit", Value: commit})
	query := options.Find().SetSort(bson.D{{Key: "value.createdat", Value: -1}, {Key: knowledgeCreatedSubmillisField, Value: -1}, {Key: "_id.snapshot", Value: -1}}).SetBatchSize(32)
	cursor, err := s.db.Collection(graphSnapshotCollection).Find(ctx, filter, query)
	if err != nil {
		return storage.GraphStatus{}, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var row graphSnapshotDocument
		if err := cursor.Decode(&row); err != nil {
			return storage.GraphStatus{}, err
		}
		if row.Value.Commit != commit {
			return storage.GraphStatus{}, errors.New("MongoDB graph history points to a different commit")
		}
		id := graphSnapshotID{Repository: repo, Snapshot: row.ID.Snapshot}
		if err := validateGraphSnapshot(id, row); err != nil {
			return storage.GraphStatus{}, err
		}
		if access.restricted {
			found, err := s.graphSnapshotHasSource(ctx, id, access.branches)
			if err != nil {
				return storage.GraphStatus{}, err
			}
			if !found {
				continue
			}
		}
		row.Value.CreatedAt = row.Value.CreatedAt.UTC()
		out.State, out.Snapshot = "ready", &row.Value
		return out, nil
	}
	return out, cursor.Err()
}

func (s *Store) graphSnapshotHasSource(ctx context.Context, id graphSnapshotID, branches []string) (bool, error) {
	filter := append(graphRepositoryFilter(id.Repository), bson.E{Key: "snapshot_id", Value: id.Snapshot},
		bson.E{Key: "state", Value: "ready"}, bson.E{Key: "branch", Value: bson.D{{Key: "$in", Value: branches}}})
	query := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := s.db.Collection(graphBuildCollection).FindOne(ctx, filter, query).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func graphRefDenied() error {
	return fault("FORBIDDEN", "This Agent does not have access to the requested Git ref or graph snapshot.")
}

// CheckRuntimeGraphAccess rechecks current authority after a graph has been traversed.
func (s *Store) CheckRuntimeGraphAccess(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) error {
	_, err := s.authorizedGraphSnapshot(ctx, ref, credential, status, false)
	return err
}

func (s *Store) authorizedGraphSnapshot(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus,
	verifyObjectKey bool) (graphSnapshotDocument, error) {
	var empty graphSnapshotDocument
	repo := runtimeRepositoryID(ref)
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	if status.Snapshot == nil || status.RepositoryRef != publicRepositoryRef(repo) || !identifier.MatchString(status.Snapshot.ID) ||
		(status.Branch != "" && !storage.ValidRepositoryBranch(status.Branch)) {
		return empty, fault("VALIDATION", "Select an existing repository graph snapshot.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (graphSnapshotDocument, error) {
		access, err := s.graphReadAccess(ctx, ref, credential)
		if err != nil {
			return empty, err
		}
		id := graphSnapshotID{Repository: repo, Snapshot: status.Snapshot.ID}
		if err := s.checkGraphSource(ctx, access, id, status.Branch); err != nil {
			return empty, err
		}
		snapshot, err := s.readGraphSnapshot(ctx, id)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, fault("NOT_FOUND", "The selected graph snapshot is no longer available.")
		}
		if err != nil {
			return empty, err
		}
		want := status.Snapshot
		if snapshot.Value.Commit != want.Commit || snapshot.Value.Profile != want.Profile || snapshot.Value.ContentSHA256 != want.ContentSHA256 {
			return empty, fault("CONFLICT", "The selected graph snapshot no longer matches its published metadata.")
		}
		if verifyObjectKey {
			err = s.verifyGraphKey(ctx, repo.Scope, snapshot.Object.KeyID, false)
		}
		return snapshot, err
	})
}

func (s *Store) checkGraphSource(ctx context.Context, access graphRefAccess, id graphSnapshotID, branch string) error {
	branches := access.branches
	if branch != "" {
		if !access.allows(branch) {
			return graphRefDenied()
		}
		inventory, err := s.readRepositoryBranchInventory(ctx, id.Repository)
		if err != nil {
			return err
		}
		if graphBranchHead(inventory, branch) == "" {
			return graphRefDenied()
		}
		branches = []string{branch}
	} else if !access.restricted {
		return nil
	}
	if len(branches) == 0 {
		return graphRefDenied()
	}
	allowed, err := s.graphSnapshotHasSource(ctx, id, branches)
	if err == nil && !allowed {
		err = graphRefDenied()
	}
	return err
}

// RuntimeGraphArtifact reads a verified ciphertext and repeats the source check before returning its bytes.
func (s *Store) RuntimeGraphArtifact(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) ([]byte, error) {
	if err := s.requireGraphObjects(); err != nil {
		return nil, err
	}
	snapshot, err := s.authorizedGraphSnapshot(ctx, ref, credential, status, true)
	if err != nil {
		return nil, err
	}
	guard, err := s.lockGraphProject(ctx, snapshot.ID.Repository.Scope, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = guard.Close() }()
	raw, err := s.openGraphBlob(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	if err := s.CheckRuntimeGraphAccess(ctx, ref, credential, status); err != nil {
		clear(raw)
		return nil, err
	}
	return raw, nil
}

func (s *Store) openGraphBlob(ctx context.Context, snapshot graphSnapshotDocument) ([]byte, error) {
	sealed, err := s.readGraphEnvelope(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	return s.decryptGraphEnvelope(snapshot, sealed)
}

func (s *Store) decryptGraphEnvelope(snapshot graphSnapshotDocument, sealed []byte) ([]byte, error) {
	project := snapshot.ID.Repository.Scope
	raw, err := s.contentKeys.Open(graphContentNamespace(project), project.Project,
		graphObjectBinding(snapshot.ID, snapshot.Value.ContentSHA256), sealed)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != snapshot.Value.ContentBytes || bytesDigest(raw) != snapshot.Value.ContentSHA256 {
		clear(raw)
		return nil, errors.New("MongoDB graph plaintext does not match its published size or digest")
	}
	return raw, nil
}
