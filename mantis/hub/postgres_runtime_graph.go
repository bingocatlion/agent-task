// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) PrepareGraphBuild(ctx context.Context, actor Actor, in GraphBuildInput) (GraphBuild, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphBuild{}, err
	}
	ref, err := s.runtimeRepositoryRef(actor, in.RepositoryRef)
	if err != nil {
		return GraphBuild{}, err
	}
	if err := validateGraphBuildInput(in); err != nil {
		return GraphBuild{}, err
	}
	return s.schema.PrepareRuntimeGraph(ctx, ref, actor.runtimeCredential, in)
}

func (s *PostgresRuntime) ReportGraphBuildFailure(ctx context.Context, actor Actor, repo RepositoryRef, id string, in GraphBuildFailure) (GraphBuild, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphBuild{}, err
	}
	ref, err := s.runtimeRepositoryRef(actor, repo)
	if err != nil {
		return GraphBuild{}, err
	}
	if err := validateGraphFailure(in); err != nil {
		return GraphBuild{}, err
	}
	return s.schema.FailRuntimeGraph(ctx, ref, actor.runtimeCredential, id, in.Code)
}

func (s *PostgresRuntime) PublishRepositoryGraph(ctx context.Context, actor Actor, repo RepositoryRef, id string, input GraphArtifactInput) (GraphPublication, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphPublication{}, err
	}
	ref, err := s.runtimeRepositoryRef(actor, repo)
	if err != nil {
		return GraphPublication{}, err
	}
	build, err := s.schema.ReadRuntimeGraphBuild(ctx, ref, actor.runtimeCredential, id)
	if err != nil {
		return GraphPublication{}, err
	}
	artifact, err := readGraphArtifact(build, input)
	if err != nil {
		return GraphPublication{}, err
	}
	return s.schema.PublishRuntimeGraph(ctx, ref, actor.runtimeCredential, build,
		storage.RuntimeGraphArtifact{Digest: input.ContentSHA256, Body: input.Artifact, Coverage: artifact.Coverage, RequestID: input.RequestID})
}

func (s *PostgresRuntime) RepositoryGraphStatus(ctx context.Context, actor Actor, in GraphStatusInput) (GraphStatus, error) {
	ref, err := s.runtimeRepositoryRef(actor, in.RepositoryRef)
	if err != nil {
		return GraphStatus{}, err
	}
	return s.schema.RuntimeGraphStatus(ctx, ref, actor.runtimeCredential, in.Branch, "")
}

func (s *PostgresRuntime) QueryRepositoryGraph(ctx context.Context, actor Actor, in GraphQueryInput) (GraphQueryResult, error) {
	ref, err := s.runtimeRepositoryRef(actor, in.RepositoryRef)
	if err != nil {
		return GraphQueryResult{}, err
	}
	if err := normalizeGraphQuery(&in); err != nil {
		return GraphQueryResult{}, err
	}
	status, err := s.schema.RuntimeGraphStatus(ctx, ref, actor.runtimeCredential, in.Branch, in.Commit)
	if err != nil {
		return GraphQueryResult{}, err
	}
	out := newGraphQueryResult(in.Scope, status)
	if status.Snapshot == nil || (in.Scope == "branch" && status.Stale) {
		return out, nil
	}
	raw, err := s.schema.RuntimeGraphArtifact(ctx, ref, actor.runtimeCredential, status)
	if err != nil {
		return GraphQueryResult{}, err
	}
	var graph codeindex.Artifact
	if err := json.Unmarshal(raw, &graph); err != nil {
		return GraphQueryResult{}, err
	}
	indexGraphSymbols(&out, graph, in)
	if !actor.Owner {
		if err := s.schema.CheckRuntimeGraphAccess(ctx, ref, actor.runtimeCredential, status); err != nil {
			return GraphQueryResult{}, err
		}
	}
	return out, nil
}
