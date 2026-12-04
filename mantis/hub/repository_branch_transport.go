// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
)

type repositoryBranches interface {
	ListRepositoryBranches(context.Context, Actor, RepositoryRef) (BranchInventory, error)
	SyncRepositoryBranches(context.Context, Actor, BranchObservation) (BranchInventory, error)
	ReplaceRepositoryRefAccess(context.Context, Actor, RefAccessInput) (RefAccessPolicy, error)
	RepositoryRefAccess(context.Context, Actor, RepositoryRef) (RefAccessPolicy, error)
}

func registerRepositoryBranchRoutes(m *http.ServeMux, s repositoryBranches) {
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories/{id}/branches", read(func(ctx context.Context, actor Actor, r *http.Request) (BranchInventory, error) {
		return s.ListRepositoryBranches(ctx, actor, RepositoryRef{Project: r.PathValue("project"), RepositoryID: r.PathValue("id")})
	}))
	m.HandleFunc("POST "+APIPrefix+"/repositories/branches/sync", action(s.SyncRepositoryBranches))
	m.HandleFunc("POST "+APIPrefix+"/repositories/ref-access", action(s.ReplaceRepositoryRefAccess))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories/{id}/ref-access", read(func(ctx context.Context, actor Actor, r *http.Request) (RefAccessPolicy, error) {
		return s.RepositoryRefAccess(ctx, actor, RepositoryRef{Project: r.PathValue("project"), RepositoryID: r.PathValue("id")})
	}))
}

func registerRepositoryBranchTools(r *mcpRegistry, s repositoryBranches) {
	tool(r, readerTool, "list_repo_branches", "List observed remote branches, commit IDs and the current default branch of a bound repository.", s.ListRepositoryBranches)
	tool(r, ownerTool, "sync_repo_branches", "Publish a complete remote Git branch observation using its expected inventory version.", s.SyncRepositoryBranches)
}
