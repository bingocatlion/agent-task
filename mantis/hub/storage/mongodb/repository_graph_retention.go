// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type graphRetentionCandidate struct {
	repository string
	object     graphblob.Candidate
}

type authorizedGraphRetention struct {
	project projectID
	receipt *storage.RuntimeKnowledgeRetentionResult
}

// RetainRuntimeKnowledge plans or removes old file revisions and unreferenced graph objects.
func (s *Store) RetainRuntimeKnowledge(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeKnowledgeRetention) (storage.RuntimeKnowledgeRetentionResult, error) {
	var zero storage.RuntimeKnowledgeRetentionResult
	if !validMemoryFileRetention(key, in.MemoryFileRetentionInput) || (in.RequestID != "" && !identifier.MatchString(in.RequestID)) ||
		in.BlobMinAgeHours < 1 || in.BlobMinAgeHours > maxFileRetentionAgeHours {
		return zero, fault("VALIDATION", "Supply valid file retention and a positive graph object age.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var fingerprint string
	if in.Apply {
		var err error
		fingerprint, err = in.Fingerprint()
		if err != nil {
			return zero, err
		}
	}
	if s.graphBlobs != nil {
		scope, err := s.authorizeGraphRetention(ctx, key, token, in, fingerprint)
		if err != nil {
			return zero, err
		}
		if scope.receipt != nil {
			return *scope.receipt, nil
		}
		guard, err := s.lockGraphProject(ctx, scope.project, in.Apply)
		if err != nil {
			return zero, err
		}
		defer func() { _ = guard.Close() }()
	}
	if in.Apply {
		return s.applyRuntimeKnowledgeRetention(ctx, key, token, in, fingerprint)
	}
	return runSingleTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeKnowledgeRetentionResult, error) {
		_, p, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		candidates, err := s.expiredGraphObjects(ctx, p.ID, p.LeaseClock.Add(-time.Duration(in.BlobMinAgeHours)*time.Hour), in.Limit)
		if err != nil {
			return zero, err
		}
		count, err := s.retainMemoryFileRevisions(ctx, p, in.MemoryFileRetentionInput)
		if err != nil {
			return zero, err
		}
		return storage.RuntimeKnowledgeRetentionResult{FileVersions: count, GraphObjects: len(candidates)}, nil
	})
}

// authorizeGraphRetention reads completed results before accessing the graph volume.
// An uncompleted request still rechecks its receipt under the maintenance lock.
func (s *Store) authorizeGraphRetention(ctx context.Context, key storage.ProjectKey, token string,
	in storage.RuntimeKnowledgeRetention, fingerprint string,
) (authorizedGraphRetention, error) {
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (authorizedGraphRetention, error) {
		p, err := s.readMemoryFileProject(ctx, key, token)
		scope := authorizedGraphRetention{project: p.ID}
		if err != nil || !in.Apply || in.RequestID == "" {
			return scope, err
		}
		receiptKey := projectCommandReceiptID(p.ID, storage.KnowledgeRetentionReceiptKey(p.ID.Project, in.RequestID))
		result, found, err := readTaskResultReceipt[storage.RuntimeKnowledgeRetentionResult](ctx, s, receiptKey, fingerprint)
		if found && err == nil {
			scope.receipt = &result
		}
		return scope, err
	})
}

// expiredGraphObjects checks every old blob against all snapshots, including historical commits.
func (s *Store) expiredGraphObjects(ctx context.Context, p projectID, cutoff time.Time, limit int) ([]graphRetentionCandidate, error) {
	query := options.Find().SetSort(bson.D{{Key: "_id.repository", Value: 1}}).SetProjection(bson.D{{Key: "_id", Value: 1}})
	repos, err := findRuntimeRows[repositoryBinding](ctx, s.db.Collection(repositoryCollection), projectTaskFilter(p), query)
	if err != nil || len(repos) == 0 {
		return nil, err
	}
	if s.graphBlobs == nil {
		return nil, fault("VALIDATION", "MongoDB graph retention requires the shared blob store for registered repositories.")
	}
	var out []graphRetentionCandidate
	for _, repo := range repos {
		if repo.ID.Scope != p || !identifier.MatchString(repo.ID.Repo) {
			return nil, errors.New("MongoDB graph retention returned a foreign repository")
		}
		directory := graphBlobDirectory(repo.ID)
		objects, err := s.graphBlobs.List(ctx, directory)
		if err != nil {
			return nil, err
		}
		slices.SortStableFunc(objects, func(a, b graphblob.Candidate) int {
			return cmp.Or(a.ModifiedAt().Compare(b.ModifiedAt()), strings.Compare(a.ContentDigest(), b.ContentDigest()))
		})
		for _, object := range objects {
			if object.ModifiedAt().IsZero() || !object.ModifiedAt().Before(cutoff) {
				continue
			}
			referenced, err := s.graphObjectReferenced(ctx, repo.ID, object.ContentDigest())
			if err != nil {
				return nil, err
			}
			if !referenced {
				out = append(out, graphRetentionCandidate{repository: repo.ID.Repo, object: object})
				if len(out) == limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}

// graphObjectReferenced tests the exact stored ciphertext digest within the repository.
func (s *Store) graphObjectReferenced(ctx context.Context, repo repositoryID, digest string) (bool, error) {
	if digest == "" {
		return false, nil // A staging file cannot be referenced by a snapshot.
	}
	if !storage.ValidSHA256(digest) || digest != strings.ToLower(digest) {
		return false, errors.New("MongoDB graph retention returned an invalid digest")
	}
	filter := append(graphRepositoryFilter(repo), bson.E{Key: "object.digest", Value: digest})
	query := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := s.db.Collection(graphSnapshotCollection).FindOne(ctx, filter, query).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}
