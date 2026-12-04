// Package codeindex defines the graph artifact shared by indexers and Hub.
package codeindex

import (
	"errors"
	"io/fs"
	"strings"
)

const MaxArtifactBytes = 128 << 20

type Profile struct {
	IndexerVersion    string `json:"indexer_version"`
	IndexConfigSHA256 string `json:"index_config_sha256"`
}

type Coverage struct {
	Scope      string   `json:"scope"`
	Files      int      `json:"files"`
	Languages  []string `json:"languages"`
	Unresolved int      `json:"unresolved"`
	Exclusions []string `json:"exclusions"`
}

type Node struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	QualifiedName string `json:"qualified_name,omitempty"`
	Kind          string `json:"kind"`
	Path          string `json:"path"`
	Line          int    `json:"line"`
	EndLine       int    `json:"end_line,omitempty"`
}

type Edge struct {
	Source string `json:"source"`
	Target string `json:"target"`
	Kind   string `json:"kind"`
	Line   int    `json:"line,omitempty"`
}

type Artifact struct {
	Commit string `json:"commit"`
	Profile
	Coverage Coverage `json:"coverage"`
	Nodes    []Node   `json:"nodes"`
	Edges    []Edge   `json:"edges"`
}

// Validate checks the normalized full-repository graph before publication.
func (a Artifact) Validate() error {
	if a.Coverage.Scope != "." || a.Coverage.Files < 0 || a.Coverage.Unresolved < 0 ||
		a.Coverage.Languages == nil || a.Coverage.Exclusions == nil || a.Nodes == nil || a.Edges == nil {
		return errors.New("graph artifact requires whole-repository coverage and both graph arrays")
	}
	ids := make(map[string]struct{}, len(a.Nodes))
	paths := make(map[string]struct{})
	for _, node := range a.Nodes {
		if node.ID == "" || node.Name == "" || node.Kind == "" || !RelativePath(node.Path) ||
			node.Line < 1 || (node.EndLine != 0 && node.EndLine < node.Line) {
			return errors.New("invalid graph symbol or source location")
		}
		if _, ok := ids[node.ID]; ok {
			return errors.New("duplicate graph symbol ID")
		}
		ids[node.ID] = struct{}{}
		paths[node.Path] = struct{}{}
	}
	if len(paths) > a.Coverage.Files {
		return errors.New("graph coverage is smaller than the represented file set")
	}
	for _, edge := range a.Edges {
		_, from := ids[edge.Source]
		_, to := ids[edge.Target]
		if !from || !to || edge.Kind == "" || edge.Line < 0 {
			return errors.New("invalid graph relationship or missing endpoint")
		}
	}
	return nil
}

func RelativePath(path string) bool {
	return path != "." && fs.ValidPath(path) && !strings.ContainsAny(path, "\\:\x00")
}
