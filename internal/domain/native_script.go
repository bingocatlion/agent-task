// SPDX-License-Identifier: GPL-3.0-only

package domain

import "strings"

// BindRepositoryFreeRunScript gives a shell node the workspace environment of a run with no repositories.
func BindRepositoryFreeRunScript(script string) string {
	return `export AGENTFLOW_WORKSPACE="$PWD"
export AGENTFLOW_EXECUTION_SCOPE='run'
export AGENTFLOW_WORK_BRANCHES=''
` + script
}

// BindRunCheckoutScript sets the same run-scoped workspace variables for a
// script whose checkout branches were frozen by the execution server.
func BindRunCheckoutScript(script string, repositories []RepositoryContext) string {
	if len(repositories) == 0 {
		return BindRepositoryFreeRunScript(script)
	}
	var branches []string
	for _, repo := range repositories {
		if !repo.ReadOnly && repo.WorkBranch != "" {
			branches = append(branches, repo.WorkspaceDir+"\t"+repo.WorkBranch+"\t"+repo.BaseBranch)
		}
	}
	manifest := strings.ReplaceAll(strings.Join(branches, "\n"), "'", `'"'"'`)
	return `export AGENTFLOW_WORKSPACE="$PWD"
export AGENTFLOW_EXECUTION_SCOPE='run'
export AGENTFLOW_WORK_BRANCHES='` + manifest + "'\n" + script
}
