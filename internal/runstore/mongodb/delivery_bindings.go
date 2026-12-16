// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Keep checkout identity separate from delivery policy. The fixed Runner only
// checks out the default branch and intentionally omits the integration branch.
type deliveryBinding struct {
	RepositoryID    string `bson:"repository_id"`
	WorkspaceDir    string `bson:"workspace_dir"`
	CloneURL        string `bson:"clone_url"`
	WorkBranch      string `bson:"work_branch"`
	DefaultBranch   string `bson:"default_branch"`
	IntegrateBranch string `bson:"integrate_branch"`
	Excluded        bool   `bson:"excluded,omitempty"`
}

func deliveryCheckout(rc domain.RepositoryContext) deliveryBinding {
	return deliveryBinding{RepositoryID: rc.RepositoryID, WorkspaceDir: rc.WorkspaceDir, CloneURL: rc.CloneURL, WorkBranch: rc.WorkBranch,
		DefaultBranch: domain.NormalizeBranchName(rc.DefaultBranch), IntegrateBranch: domain.NormalizeBranchName(rc.IntegrateBranch), Excluded: rc.ReadOnly || rc.AlignOnly}
}

func (r *RunsRepo) freezeDeliveryBindings(ctx context.Context, run domain.Run) ([]deliveryBinding, error) {
	var bindings []deliveryBinding
	for _, rc := range run.RepositoryContexts() {
		b := deliveryCheckout(rc)
		if !b.Excluded && b.IntegrateBranch == "" && b.RepositoryID != "" {
			repo, err := readRepository(ctx, r.db, b.RepositoryID)
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return nil, err
			}
			if err == nil && repo.ProjectID == run.ExecutionContext.ProjectID && domain.NormalizeBranchName(repo.DefaultBranch) == b.DefaultBranch {
				clone, _, err := gitwork.GitHTTPRepositoryURL(repo.CloneURL)
				remote, _, remoteErr := gitwork.GitHTTPRepositoryURL(b.CloneURL)
				if err == nil && remoteErr == nil && strings.TrimSuffix(clone, ".git") == strings.TrimSuffix(remote, ".git") {
					b.IntegrateBranch = domain.NormalizeBranchName(repo.IntegrateBranch)
				}
			}
		}
		bindings = append(bindings, b)
	}
	return bindings, nil
}

func (d issueDispatchReceipt) deliveryBindings() []deliveryBinding {
	if len(d.Bindings) > 0 {
		return d.Bindings
	}
	// Pre-existing receipts can only attest to the primary checkout.
	return []deliveryBinding{deliveryCheckout(d.Task.Repository)}
}

func (d issueDispatchReceipt) deliveryRepository(id string) (deliveryBinding, bool) {
	for _, b := range d.deliveryBindings() {
		if b.RepositoryID == id && !b.Excluded {
			return b, true
		}
	}
	return deliveryBinding{}, false
}

func (b deliveryBinding) matches(rc domain.RepositoryContext) bool {
	actual := deliveryCheckout(rc)
	if actual.IntegrateBranch == "" {
		actual.IntegrateBranch = b.IntegrateBranch
	}
	return actual == b
}
