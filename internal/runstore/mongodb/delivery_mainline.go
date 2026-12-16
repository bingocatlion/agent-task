// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// A credential rotation or host re-approval invalidates checks begun under
// the previous authority. Do not read tokens in an analytics snapshot.
func (r *GitHTTPSRepo) MRHostRevision(ctx context.Context, owner int64, host string) (deliverystore.HostRevision, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (deliverystore.HostRevision, error) {
		return readGitLabRevision(ctx, r.db, owner, host)
	})
}

func readGitLabRevision(ctx context.Context, db *mongo.Database, owner int64, host string) (deliverystore.HostRevision, error) {
	var zero deliverystore.HostRevision
	var approval gitHTTPSHostDoc
	if err := db.Collection(gitHTTPSHostEntries).FindOne(ctx, idFilter(host)).Decode(&approval); err != nil {
		return zero, err
	}
	entry, err := approval.host()
	if err != nil || entry.Platform != domain.GitPlatformGitLab || entry.Host != host {
		return zero, err
	}
	if err := (&GitHTTPSRepo{db: db}).requireOwner(ctx, owner); err != nil {
		return zero, err
	}
	var credential gitHTTPSCredentialDoc
	projection := options.FindOne().SetProjection(bson.M{"token_box": 0})
	if err := db.Collection(gitHTTPSCredentialEntries).FindOne(ctx, gitHTTPSCredentialFilter(owner, gitHTTPSCredentialID(host)), projection).Decode(&credential); err != nil {
		return zero, err
	}
	if credential.Authority != host || credential.Platform != entry.Platform {
		return zero, nil
	}
	return deliverystore.HostRevision{Approval: entry.Revision, CredentialNS: credential.UpdatedAtNS}, nil
}

func (r *DeliveryRepo) currentMainlineAuthority(ctx context.Context, c deliverystore.PollClaim, check deliverystore.MainlineCheck, lock bool) (bool, error) {
	platform, host, _, ok := domain.ExternalMRProject(c.Row.MRProject)
	if !ok || platform != domain.GitPlatformGitLab || !check.Valid(c.Integration) {
		return false, nil
	}
	owner := c.Row.RegisteredBy
	revision, err := readGitLabRevision(ctx, r.db, owner, host)
	if errors.Is(err, mongo.ErrNoDocuments) || errors.Is(err, gitcredentialstore.ErrCredentialMissing) {
		return false, nil
	}
	if err != nil || revision != check.Authority {
		return false, err
	}
	if lock {
		// Snapshot reads alone cannot fence concurrent revocation or replacement.
		for _, guard := range []struct {
			collection string
			key        any
		}{
			{accountEntries, owner}, {gitHTTPSHostEntries, host}, {gitHTTPSCredentialEntries, gitHTTPSCredentialKey(owner, gitHTTPSCredentialID(host))},
		} {
			result, err := r.db.Collection(guard.collection).UpdateOne(ctx, idFilter(guard.key), bson.M{"$inc": bson.M{"write_guard": 1}})
			if err != nil {
				return false, err
			}
			if result.MatchedCount != 1 {
				return false, mongo.ErrNoDocuments
			}
		}
	}
	return true, nil
}

func (r *DeliveryRepo) integrationFor(ctx context.Context, c deliverystore.PollClaim, o deliverystore.MRObservation) (deliverystore.Integration, error) {
	var zero deliverystore.Integration
	platform, _, _, ok := domain.ExternalMRProject(c.Row.MRProject)
	if !ok || platform != domain.GitPlatformGitLab || c.RunID == "" || o.State != "merged" || o.MergedAt.IsZero() || o.MergedAt.After(o.CheckedAt) || o.Merge.ProjectID <= 0 {
		return zero, nil
	}
	var receipt issueDispatchReceipt
	if err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": c.RunID}).Decode(&receipt); err != nil {
		return zero, err
	}
	repo, err := readRepository(ctx, r.db, c.RepositoryID)
	if err != nil {
		return zero, err
	}
	i := deliverystore.Integration{Merge: o.Merge, Default: domain.NormalizeBranchName(repo.DefaultBranch), Target: domain.NormalizeBranchName(repo.IntegrateBranch)}
	frozen := receipt.Task.Repository
	if !i.Valid() || i.Target != o.Target || i.Default != domain.NormalizeBranchName(frozen.DefaultBranch) || i.Target != domain.NormalizeBranchName(frozen.IntegrateBranch) {
		return zero, nil
	}
	return i, nil
}
