// SPDX-License-Identifier: GPL-3.0-only

package gitcredentialstore

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
	"agentflow/internal/repositorystore"
)

var ErrFixedCheckout = errors.New("invalid frozen Git HTTPS checkout")

// FreezeFixedRepositories accepts the caller's selection, while taking
// origin coordinates and the base branch exclusively from the project catalog.
func FreezeFixedRepositories(projectID, dispatchKey string, selected []domain.RepositoryContext,
	lookup func(string) (domain.Repository, bool),
) ([]domain.RepositoryContext, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	key := sha256.Sum256([]byte(projectID + "\x00" + strings.TrimSpace(dispatchKey)))
	suffix := fmt.Sprintf("mantis-%x", key[:16])
	snapshots := make([]domain.RepositoryContext, 0, len(selected))
	names := make([]domain.RepositoryContext, 0, len(selected))
	for _, selection := range selected {
		definition, found := lookup(selection.RepositoryID)
		if !found || definition.ProjectID != projectID {
			return nil, apperr.New(apperr.NotFound, "当前项目仓库不存在")
		}
		remote, repoName, err := gitwork.GitHTTPRepositoryURL(definition.CloneURL)
		endpoint, https := gitwork.GitHTTPRemoteEndpoint(remote)
		base := strings.TrimSpace(definition.DefaultBranch)
		if err != nil || !https || endpoint.Scheme != "https" || definition.LocalPath != "" ||
			definition.Provider == domain.RepositoryProviderSSH || definition.Provider == domain.RepositoryProviderHTTP ||
			repositorystore.Validate(definition, false) != nil || !domain.ValidNewWorkBranchName(base) {
			return nil, fmt.Errorf("%w: repository %q needs stored HTTPS and a literal default branch", ErrFixedCheckout, definition.ID)
		}
		if selection.RequireExistingWorkBranch || selection.CreateNewWorkBranch || selection.WorkBranch != "" || selection.AlignOnly ||
			selection.BaseBranch != "" && strings.TrimSpace(selection.BaseBranch) != base {
			return nil, fmt.Errorf("%w: repository branch selection uses the stored default", ErrFixedCheckout)
		}
		snapshot := domain.RepositoryContext{RepositoryID: definition.ID, Provider: definition.Provider,
			Name: definition.Name, CloneURL: remote, BaseBranch: base, DefaultBranch: base, ReadOnly: selection.ReadOnly}
		if definition.WebURL != "" {
			snapshot.WebURL, _, _ = gitwork.GitHTTPRepositoryURL(definition.WebURL)
		}
		if !snapshot.ReadOnly {
			prefix := domain.DefaultWorkBranchPrefix
			if naming := definition.WorkBranchNaming; naming != nil {
				if naming.Mode != domain.WorkBranchNamingPrefix {
					return nil, fmt.Errorf("%w: repository %q requires AI branch naming", ErrFixedCheckout, definition.ID)
				}
				prefix = strings.TrimSpace(naming.Prefix)
			}
			branch := prefix + suffix
			if !domain.ValidNewWorkBranchName(branch) || branch == "agentflow-base" || branch == "main" || branch == "master" ||
				domain.SameGitBranch(branch, definition.DefaultBranch) || domain.SameGitBranch(branch, definition.IntegrateBranch) {
				return nil, fmt.Errorf("%w: generated work branch conflicts with protected branches", ErrFixedCheckout)
			}
			snapshot.WorkBranch = branch
		}
		pathName := domain.NormalizeRepositoryDirName(domain.RepositoryContext{Name: strings.ToLower(definition.Name)})
		if pathName == "repo" && !strings.EqualFold(strings.TrimSpace(definition.Name), "repo") {
			pathName = repoName
		}
		names = append(names, domain.RepositoryContext{Name: strings.ToLower(pathName)})
		snapshots = append(snapshots, snapshot)
	}
	domain.AssignRepositoryDirs(names)
	for i := range snapshots {
		snapshots[i].WorkspaceDir = names[i].WorkspaceDir
	}
	return snapshots, nil
}

func ValidateFixedRepositories(repositories []domain.RepositoryContext) error {
	for _, r := range repositories {
		remote, _, err := gitwork.GitHTTPRepositoryURL(r.CloneURL)
		endpoint, valid := gitwork.GitHTTPRemoteEndpoint(remote)
		if err != nil || !valid || endpoint.Scheme != "https" || remote != r.CloneURL || r.RepositoryID == "" || r.WorkspaceDir == "" ||
			r.LocalPath != "" || r.AlignOnly || r.IntegrateBranch != "" || r.RequireExistingWorkBranch || r.CreateNewWorkBranch ||
			!domain.ValidNewWorkBranchName(r.BaseBranch) || (!r.ReadOnly && !domain.ValidNewWorkBranchName(r.WorkBranch)) || r.ReadOnly && r.WorkBranch != "" {
			return ErrFixedCheckout
		}
	}
	return nil
}
