// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"fmt"
	"strings"

	"agentflow/internal/domain"
)

// NormalizeBaseBranch accepts branch names, never revision expressions or
// command options. Empty creates a new branch from the configured main branch.
// Keep case and prefixes intact: both are meaningful parts of a Git branch name.
func NormalizeBaseBranch(raw string) (string, error) {
	branch := strings.TrimSpace(raw)
	if branch == "" {
		return "", nil
	}
	if !domain.ValidGitBranchName(branch) {
		return "", fmt.Errorf("工作分支名称无效，请填写已有分支名称，例如 feature/my-feature")
	}
	return branch, nil
}

func validateIssueBaseBranchRepositories(branch string, repositories []domain.Repository) error {
	if branch == "" {
		return nil
	}
	if len(repositories) == 0 {
		return fmt.Errorf("指定已有工作分支前请先选择代码仓库")
	}
	if len(repositories) > 1 {
		return fmt.Errorf("baseBranch 仅支持单个代码仓库；多个仓库请通过 repositoryBranches 分别指定继续开发分支")
	}
	if SharedRepositoryBranch(branch, repositories[0]) {
		return fmt.Errorf("不能直接在共享分支 %s 上开发，请填写已有功能分支或留空从配置主分支新建工作分支", branch)
	}
	return nil
}

// SharedRepositoryBranch reports whether branch is a main or integration branch that
// work must never be committed to directly.
func SharedRepositoryBranch(branch string, repository domain.Repository) bool {
	branch = strings.TrimSpace(branch)
	if branch == "" {
		return false
	}
	for _, shared := range []string{repository.DefaultBranch, repository.IntegrateBranch, "master", "main"} {
		if branch == strings.TrimSpace(shared) {
			return true
		}
	}
	return false
}

// A supplied repositoryBranches map is authoritative, including an empty map
// that restores automatic branch creation for every bound repository.
func NormalizeRepositoryBranches(issue *domain.Issue, repositories []domain.Repository) error {
	if issue.RepositoryBranches == nil {
		branch, err := NormalizeBaseBranch(issue.BaseBranch)
		if err != nil {
			return err
		}
		issue.BaseBranch = branch
		return validateIssueBaseBranchRepositories(branch, repositories)
	}
	bound := make(map[string]domain.Repository, len(repositories))
	for _, repository := range repositories {
		bound[repository.ID] = repository
	}
	branches := make(map[string]string, len(issue.RepositoryBranches))
	for id, raw := range issue.RepositoryBranches {
		repository, ok := bound[id]
		if !ok {
			return fmt.Errorf("继续开发分支指定了未绑定的代码仓库 %s", id)
		}
		branch, err := NormalizeBaseBranch(raw)
		if err == nil {
			err = validateIssueBaseBranchRepositories(branch, []domain.Repository{repository})
		}
		if err != nil {
			return fmt.Errorf("仓库 %s：%w", repository.Name, err)
		}
		if branch != "" {
			branches[id] = branch
		}
	}
	issue.RepositoryBranches = branches
	issue.BaseBranch = ""
	if len(repositories) == 1 {
		issue.BaseBranch = branches[repositories[0].ID]
	}
	return nil
}
