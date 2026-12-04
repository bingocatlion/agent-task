package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage/sqlite"
)

type GraphQueryInput struct {
	RepositoryRef
	Scope     string `json:"scope"`
	Branch    string `json:"branch,omitempty"`
	Commit    string `json:"commit,omitempty"`
	Symbol    string `json:"symbol"`
	Direction string `json:"direction,omitempty"`
	EdgeKind  string `json:"edge_kind,omitempty"`
	Depth     int    `json:"depth,omitempty"`
	Limit     int    `json:"limit,omitempty"`
}

type GraphQueryResult struct {
	Scope     string           `json:"scope"`
	Status    GraphStatus      `json:"status"`
	Matches   []string         `json:"matches"`
	Nodes     []codeindex.Node `json:"nodes"`
	Edges     []codeindex.Edge `json:"edges"`
	Truncated bool             `json:"truncated"`
}

func (s *Store) QueryRepositoryGraph(ctx context.Context, actor Actor, in GraphQueryInput) (GraphQueryResult, error) {
	if _, err := s.GetRepository(ctx, actor, in.Project, in.RepositoryID); err != nil {
		return GraphQueryResult{}, err
	}
	if err := normalizeGraphQuery(&in); err != nil {
		return GraphQueryResult{}, err
	}
	status, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (GraphStatus, error) {
		access, err := s.readRefAccess(ctx, tx, actor, in.RepositoryRef)
		if err != nil {
			return GraphStatus{}, err
		}
		if in.Scope == "commit" {
			return committedGraphStatus(ctx, tx, in.RepositoryRef, access, in.Commit)
		}
		return repositoryGraphStatus(ctx, tx, GraphStatusInput{RepositoryRef: in.RepositoryRef, Branch: in.Branch}, access)
	})
	if err != nil {
		return GraphQueryResult{}, err
	}
	out := newGraphQueryResult(in.Scope, status)
	if status.Snapshot == nil || (in.Scope == "branch" && status.Stale) {
		return out, nil
	}
	graph, err := s.loadGraphArtifact(ctx, in.RepositoryRef, *status.Snapshot)
	if err != nil {
		return GraphQueryResult{}, err
	}
	indexGraphSymbols(&out, graph, in)
	if !actor.Owner {
		// Blob IO spans the SQL snapshot. Recheck revocation before returning
		// symbols from a request that was in flight during a token change.
		if err := s.recheckGraphAccess(ctx, actor, in.RepositoryRef, status); err != nil {
			return GraphQueryResult{}, err
		}
	}
	return out, nil
}

func newGraphQueryResult(scope string, status GraphStatus) GraphQueryResult {
	return GraphQueryResult{Scope: scope, Status: status, Matches: []string{}, Nodes: []codeindex.Node{}, Edges: []codeindex.Edge{}}
}

func normalizeGraphQuery(in *GraphQueryInput) error {
	switch in.Scope {
	case "branch":
		if !validBranchName(in.Branch) || in.Commit != "" {
			return fault("VALIDATION", "Branch queries require exactly one branch name.")
		}
	case "commit":
		if !validBranchCommit(in.Commit) || in.Branch != "" {
			return fault("VALIDATION", "Commit queries require exactly one Git commit ID.")
		}
	case "default":
		if in.Branch != "" || in.Commit != "" {
			return fault("VALIDATION", "The default graph is selected without a branch or commit parameter.")
		}
	default:
		return fault("VALIDATION", "Select a graph explicitly using scope branch, commit or default.")
	}
	in.Symbol = strings.TrimSpace(in.Symbol)
	if in.Symbol == "" || len(in.Symbol) > 256 || len(in.EdgeKind) > 64 ||
		in.Depth < 0 || in.Depth > 3 || in.Limit < 0 || in.Limit > 100 {
		return fault("VALIDATION", "A symbol is required. Depth is at most three and the node limit at most one hundred.")
	}
	switch in.Direction {
	case "":
		in.Direction = "both"
	case "both", "incoming", "outgoing":
	default:
		return fault("VALIDATION", "Graph direction must be both, incoming or outgoing.")
	}
	if in.Limit == 0 {
		in.Limit = 20
	}
	return nil
}

func committedGraphStatus(ctx context.Context, tx *sql.Tx, ref RepositoryRef, access refAccess, commit string) (GraphStatus, error) {
	out := GraphStatus{RepositoryRef: ref, State: "not_indexed"}
	id, err := sqlite.ReadVisibleCommitGraphSnapshotID(ctx, tx, ref.RepositoryID, commit, access.restricted, access.agent)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return GraphStatus{}, err
	}
	snapshot, err := sqlite.ReadGraphSnapshot(ctx, tx, ref.RepositoryID, id)
	if err != nil {
		return GraphStatus{}, err
	}
	out.Snapshot, out.State = &snapshot, "ready"
	return out, nil
}

func (s *Store) recheckGraphAccess(ctx context.Context, actor Actor, ref RepositoryRef, status GraphStatus) error {
	_, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (struct{}, error) {
		access, err := s.readRefAccess(ctx, tx, actor, ref)
		if err != nil || !access.restricted {
			return struct{}{}, err
		}
		if status.Branch != "" {
			if !access.allowsBranch(status.Branch) {
				return struct{}{}, fault("FORBIDDEN", "This Agent does not have access to the requested Git ref.")
			}
			return struct{}{}, nil
		}
		err = sqlite.CheckGraphSnapshotGrant(ctx, tx, ref.RepositoryID, status.Snapshot.ID, access.agent)
		if errors.Is(err, sql.ErrNoRows) {
			err = fault("FORBIDDEN", "This Agent no longer has access to the selected graph snapshot.")
		}
		return struct{}{}, err
	})
	return err
}

func (s *Store) loadGraphArtifact(ctx context.Context, ref RepositoryRef, snapshot GraphSnapshot) (codeindex.Artifact, error) {
	// Retention may reclaim a superseded ciphertext while WAL still exposes its reference.
	raw, err := withGraphMaintenance(ctx, s, func() ([]byte, error) {
		return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]byte, error) {
			protection, err := s.readContentProtection(ctx, tx)
			if err != nil {
				return nil, err
			}
			object, err := graphObjectFor(ctx, tx, ref.RepositoryID, snapshot.ContentSHA256)
			if err != nil {
				return nil, err
			}
			return s.openProtectedGraph(ctx, protection, ref, snapshot.ContentSHA256, snapshot.ContentBytes, object)
		})
	})
	if err != nil {
		return codeindex.Artifact{}, err
	}
	var graph codeindex.Artifact
	err = json.Unmarshal(raw, &graph)
	return graph, err
}

func indexGraphSymbols(out *GraphQueryResult, graph codeindex.Artifact, in GraphQueryInput) {
	all := make(map[string]codeindex.Node, len(graph.Nodes))
	byName, byPartial := []codeindex.Node{}, []codeindex.Node{}
	symbol := strings.ToLower(in.Symbol)
	for _, node := range graph.Nodes {
		all[node.ID] = node
		name, qualified := strings.ToLower(node.Name), strings.ToLower(node.QualifiedName)
		switch {
		case name == symbol || qualified == symbol:
			if len(byName) <= in.Limit {
				byName = append(byName, node)
			}
		case strings.Contains(name, symbol) || strings.Contains(qualified, symbol):
			if len(byPartial) <= in.Limit {
				byPartial = append(byPartial, node)
			}
		}
	}
	seeds := byName
	if len(seeds) == 0 {
		seeds = byPartial
	}
	if len(seeds) > in.Limit {
		seeds = seeds[:in.Limit]
		out.Truncated = true
	}
	visited := make(map[string]bool)
	frontier := make(map[string]bool)
	for _, node := range seeds {
		out.Nodes = append(out.Nodes, node)
		out.Matches = append(out.Matches, node.ID)
		visited[node.ID] = true
		frontier[node.ID] = true
	}
	walkGraphEdges(out, graph.Edges, in, all, visited, frontier)
}

func walkGraphEdges(out *GraphQueryResult, allEdges []codeindex.Edge, in GraphQueryInput, nodes map[string]codeindex.Node, visited, frontier map[string]bool) {
	seenEdges := make(map[codeindex.Edge]bool)
	for hop := 0; hop < in.Depth && len(frontier) > 0; hop++ {
		next := make(map[string]bool)
		for _, edge := range allEdges {
			if seenEdges[edge] || (in.EdgeKind != "" && edge.Kind != in.EdgeKind) {
				continue
			}
			target := edgeNeighbor(edge, frontier, in.Direction)
			if target == "" {
				continue
			}
			if len(out.Edges) >= in.Limit*4 || (!visited[target] && len(out.Nodes) >= in.Limit) {
				out.Truncated = true
				continue
			}
			out.Edges = append(out.Edges, edge)
			seenEdges[edge] = true
			if !visited[target] {
				visited[target] = true
				next[target] = true
				out.Nodes = append(out.Nodes, nodes[target])
			}
		}
		frontier = next
	}
}

func edgeNeighbor(edge codeindex.Edge, frontier map[string]bool, direction string) string {
	if direction != "incoming" && frontier[edge.Source] {
		return edge.Target
	}
	if direction != "outgoing" && frontier[edge.Target] {
		return edge.Source
	}
	return ""
}
