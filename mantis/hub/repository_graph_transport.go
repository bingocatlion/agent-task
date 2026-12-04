// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/codeindex"
)

type repositoryGraphs interface {
	PrepareGraphBuild(context.Context, Actor, GraphBuildInput) (GraphBuild, error)
	PublishRepositoryGraph(context.Context, Actor, RepositoryRef, string, GraphArtifactInput) (GraphPublication, error)
	ReportGraphBuildFailure(context.Context, Actor, RepositoryRef, string, GraphBuildFailure) (GraphBuild, error)
	RepositoryGraphStatus(context.Context, Actor, GraphStatusInput) (GraphStatus, error)
	QueryRepositoryGraph(context.Context, Actor, GraphQueryInput) (GraphQueryResult, error)
}

func registerRepositoryGraphTools(r *mcpRegistry, s repositoryGraphs) {
	tool(r, readerTool, "get_repo_graph_status", "Read the latest code graph and its freshness for a repository branch, selecting the default branch when omitted.", s.RepositoryGraphStatus)
	tool(r, readerTool, "query_repo_graph", "Query a symbol in an explicit branch, commit or default baseline graph. Use a depth from 1 to 3 to include relationships.", s.QueryRepositoryGraph)
}

func registerRepositoryGraphRoutes(m *http.ServeMux, s repositoryGraphs) {
	m.HandleFunc("POST "+APIPrefix+"/graphs/builds", action(s.PrepareGraphBuild))
	m.HandleFunc("POST "+APIPrefix+"/graphs/query", action(s.QueryRepositoryGraph))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories/{id}/graphs/status", read(func(ctx context.Context, actor Actor, r *http.Request) (GraphStatus, error) {
		ref := RepositoryRef{Project: r.PathValue("project"), RepositoryID: r.PathValue("id")}
		return s.RepositoryGraphStatus(ctx, actor, GraphStatusInput{RepositoryRef: ref, Branch: r.URL.Query().Get("branch")})
	}))
	m.HandleFunc("POST "+APIPrefix+"/projects/{project}/repositories/{id}/graphs/builds/{build}/publish", read(func(ctx context.Context, actor Actor, r *http.Request) (GraphPublication, error) {
		if err := ownerOnly(actor); err != nil {
			return GraphPublication{}, err
		}
		var input GraphArtifactInput
		if err := decodeActionBody(r.Body, codeindex.MaxArtifactBytes+1024, &input); err != nil {
			return GraphPublication{}, err
		}
		ref := RepositoryRef{Project: r.PathValue("project"), RepositoryID: r.PathValue("id")}
		return s.PublishRepositoryGraph(ctx, actor, ref, r.PathValue("build"), input)
	}))
	m.HandleFunc("POST "+APIPrefix+"/projects/{project}/repositories/{id}/graphs/builds/{build}/fail", read(func(ctx context.Context, actor Actor, r *http.Request) (GraphBuild, error) {
		if err := ownerOnly(actor); err != nil {
			return GraphBuild{}, err
		}
		var input GraphBuildFailure
		if err := decodeActionBody(r.Body, 1024, &input); err != nil {
			return GraphBuild{}, err
		}
		ref := RepositoryRef{Project: r.PathValue("project"), RepositoryID: r.PathValue("id")}
		return s.ReportGraphBuildFailure(ctx, actor, ref, r.PathValue("build"), input)
	}))
}
