// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

const (
	graphBuildCollection    = "repository_graph_builds"
	graphTargetCollection   = "repository_graph_targets"
	graphSnapshotCollection = "repository_graph_snapshots"
)

type graphBuildID struct {
	Repository repositoryID `bson:",inline"`
	Build      string       `bson:"build"`
}

type graphTargetID struct {
	Repository repositoryID `bson:",inline"`
	Branch     string       `bson:"branch"`
}

type graphSnapshotID struct {
	Repository repositoryID `bson:",inline"`
	Snapshot   string       `bson:"snapshot"`
}

type graphBuildDocument struct {
	ID          graphBuildID      `bson:"_id"`
	Branch      string            `bson:"branch"`
	Commit      string            `bson:"commit"`
	Profile     codeindex.Profile `bson:"profile"`
	State       string            `bson:"state"`
	SnapshotID  string            `bson:"snapshot_id,omitempty"`
	FailureCode string            `bson:"failure_code,omitempty"`
	Created     time.Time         `bson:"created_at"`
}

type graphTarget struct {
	ID      graphTargetID `bson:"_id"`
	Desired string        `bson:"desired"`
	Current string        `bson:"current,omitempty"`
}

type graphObject struct {
	Digest string `bson:"digest"`
	Size   int64  `bson:"size"`
	KeyID  string `bson:"key_id"`
}

type graphSnapshotDocument struct {
	ID     graphSnapshotID       `bson:"_id"`
	Value  storage.GraphSnapshot `bson:"value"`
	Object graphObject           `bson:"object"`
}

func publicRepositoryRef(repo repositoryID) storage.RepositoryRef {
	return storage.RepositoryRef{Project: repo.Scope.Project, RepositoryID: repo.Repo}
}

func (doc graphBuildDocument) runtimeBuild() storage.GraphBuild {
	input := storage.GraphBuildInput{RepositoryRef: publicRepositoryRef(doc.ID.Repository), Branch: doc.Branch, Profile: doc.Profile}
	return storage.GraphBuild{GraphBuildInput: input, ID: doc.ID.Build, Commit: doc.Commit, State: doc.State,
		SnapshotID: doc.SnapshotID, FailureCode: doc.FailureCode}
}

func validGraphProfile(p codeindex.Profile) bool {
	return identifier.MatchString(p.IndexerVersion) && storage.ValidSHA256(p.IndexConfigSHA256)
}

func graphBranchHead(inventory storage.RuntimeBranchInventory, branch string) string {
	for _, candidate := range inventory.Branches {
		if candidate.Name == branch {
			return candidate.Commit
		}
	}
	return ""
}

func graphRepositoryFilter(repo repositoryID) bson.D {
	return append(projectTaskFilter(repo.Scope), bson.E{Key: "_id.repository", Value: repo.Repo})
}

// removeDeletedBranchTargets preserves immutable build and snapshot history.
func (s *Store) removeDeletedBranchTargets(ctx context.Context, repo repositoryID, prior, next []storage.RepositoryBranch) error {
	if len(prior) == 0 {
		return nil
	}
	active := make(map[string]bool, len(next))
	for _, branch := range next {
		active[branch.Name] = true
	}
	removed := make([]string, 0)
	for _, branch := range prior {
		if !active[branch.Name] {
			removed = append(removed, branch.Name)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	filter := append(graphRepositoryFilter(repo), bson.E{Key: "_id.branch", Value: bson.D{{Key: "$in", Value: removed}}})
	_, err := s.db.Collection(graphTargetCollection).DeleteMany(ctx, filter)
	return err
}

func graphSnapshotKey(repo repositoryID, commit string, profile codeindex.Profile) graphSnapshotID {
	value := digestCredential(repo.Repo + "\x00" + commit + "\x00" + profile.IndexerVersion + "\x00" + profile.IndexConfigSHA256)
	return graphSnapshotID{Repository: repo, Snapshot: "graph_" + value}
}

func (s *Store) readGraphBuild(ctx context.Context, id graphBuildID) (graphBuildDocument, error) {
	var row graphBuildDocument
	err := s.db.Collection(graphBuildCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, fault("NOT_FOUND", "Graph build not found in this repository.")
	}
	if err == nil && (row.ID != id || !storage.ValidRepositoryBranch(row.Branch) ||
		!storage.ValidRepositoryCommit(row.Commit) || !validGraphProfile(row.Profile) || !row.validState()) {
		err = errors.New("MongoDB graph build metadata is inconsistent")
	}
	return row, err
}

func (doc graphBuildDocument) validState() bool {
	switch doc.State {
	case "building":
		return doc.SnapshotID == "" && doc.FailureCode == ""
	case "failed":
		return doc.SnapshotID == "" && validGraphFailure(doc.FailureCode)
	case "ready":
		return doc.SnapshotID == graphSnapshotKey(doc.ID.Repository, doc.Commit, doc.Profile).Snapshot && doc.FailureCode == ""
	default:
		return false
	}
}

func (s *Store) readGraphTarget(ctx context.Context, id graphTargetID) (graphTarget, error) {
	var target graphTarget
	err := s.db.Collection(graphTargetCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&target)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return graphTarget{ID: id}, nil
	}
	if err == nil && (target.ID != id || !identifier.MatchString(target.Desired) ||
		(target.Current != "" && !identifier.MatchString(target.Current))) {
		err = errors.New("MongoDB graph target metadata is inconsistent")
	}
	return target, err
}

func (s *Store) readGraphSnapshot(ctx context.Context, id graphSnapshotID) (graphSnapshotDocument, error) {
	var row graphSnapshotDocument
	err := s.db.Collection(graphSnapshotCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if err == nil {
		err = validateGraphSnapshot(id, row)
	}
	row.Value.CreatedAt = row.Value.CreatedAt.UTC()
	return row, err
}

func validateGraphSnapshot(id graphSnapshotID, doc graphSnapshotDocument) error {
	value := doc.Value
	if doc.ID != id || value.ID != id.Snapshot || !storage.ValidRepositoryCommit(value.Commit) || !validGraphProfile(value.Profile) ||
		graphSnapshotKey(id.Repository, value.Commit, value.Profile) != id || value.CreatedAt.IsZero() ||
		!storage.ValidSHA256(value.ContentSHA256) || value.ContentBytes < 1 || value.ContentBytes > codeindex.MaxArtifactBytes ||
		!storage.ValidSHA256(doc.Object.Digest) || doc.Object.Digest == value.ContentSHA256 ||
		doc.Object.Size <= value.ContentBytes || doc.Object.Size > value.ContentBytes+128 || doc.Object.KeyID == "" {
		return errors.New("MongoDB graph snapshot metadata is inconsistent")
	}
	return nil
}
