package codeindex

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	_ "modernc.org/sqlite"
)

const codeGraphVersion = "1.5.0"
const codeGraphSchema = 8

// CodeGraph maps the verified upstream SQLite schema to the portable Hub
// artifact. The producer's index directory remains in its isolated checkout.
type CodeGraph struct{}

func (CodeGraph) Profile(ctx context.Context, root string) (Profile, error) {
	raw, err := runCodeGraph(ctx, root, "--version")
	if err != nil {
		return Profile{}, errors.New("CodeGraph 1.5.0 must be installed on the indexing machine")
	}
	if strings.TrimSpace(string(raw)) != codeGraphVersion {
		return Profile{}, errors.New("unsupported CodeGraph version, expected 1.5.0")
	}
	const policy = "mantis-codegraph-v1/full-checkout: omit symlinks, submodules and existing index data"
	digest := sha256.New()
	_, _ = io.WriteString(digest, policy)
	if config, err := os.Open(filepath.Join(root, "codegraph.json")); err == nil {
		n, readErr := io.Copy(digest, io.LimitReader(config, (1<<20)+1))
		if err := errors.Join(readErr, config.Close()); err != nil {
			return Profile{}, err
		}
		if n > 1<<20 {
			return Profile{}, errors.New("codegraph.json exceeds one MiB")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Profile{}, err
	}
	return Profile{IndexerVersion: "codegraph-" + codeGraphVersion, IndexConfigSHA256: hex.EncodeToString(digest.Sum(nil))}, nil
}

type codeGraphStatus struct {
	Initialized bool     `json:"initialized"`
	Version     string   `json:"version"`
	FileCount   int      `json:"fileCount"`
	NodeCount   int      `json:"nodeCount"`
	EdgeCount   int      `json:"edgeCount"`
	Languages   []string `json:"languages"`
	Index       struct {
		BuiltWithVersion string `json:"builtWithVersion"`
		State            string `json:"state"`
	} `json:"index"`
}

func (CodeGraph) Build(ctx context.Context, root, commit string, profile Profile) (Artifact, error) {
	if _, err := runCodeGraph(ctx, root, "init"); err != nil {
		return Artifact{}, errors.New("CodeGraph could not finish indexing the isolated checkout")
	}
	raw, err := runCodeGraph(ctx, root, "status", "--json")
	if err != nil {
		return Artifact{}, errors.New("could not verify the CodeGraph index status")
	}
	var status codeGraphStatus
	if err := json.Unmarshal(raw, &status); err != nil || !status.Initialized || status.Version != codeGraphVersion ||
		status.Index.State != "complete" {
		return Artifact{}, errors.New("CodeGraph did not produce a complete index using the pinned version")
	}
	empty := status.FileCount == 0 && status.NodeCount == 0 && status.EdgeCount == 0
	if status.Index.BuiltWithVersion != codeGraphVersion && !(empty && status.Index.BuiltWithVersion == "") {
		return Artifact{}, errors.New("CodeGraph artifact was built with a different indexer version")
	}
	return readCodeGraphArtifact(ctx, root, commit, profile, status)
}

func runCodeGraph(ctx context.Context, root string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "codegraph", args...)
	cmd.Dir = root
	cmd.Env = []string{}
	for _, value := range os.Environ() {
		name, _, _ := strings.Cut(value, "=")
		switch strings.ToUpper(name) {
		case "PATH", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TMPDIR", "TMP", "TEMP", "SYSTEMROOT", "WINDIR",
			"PATHEXT", "COMSPEC", "LANG", "LC_ALL", "LC_CTYPE":
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "CODEGRAPH_TELEMETRY=0", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	return cmd.Output()
}

func readCodeGraphArtifact(ctx context.Context, root, commit string, profile Profile, status codeGraphStatus) (Artifact, error) {
	file := filepath.ToSlash(filepath.Join(root, ".codegraph", "codegraph.db"))
	if runtime.GOOS == "windows" && !strings.HasPrefix(file, "/") {
		file = "/" + file
	}
	uri := url.URL{Scheme: "file", Path: file, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return Artifact{}, err
	}
	defer func() { _ = db.Close() }()
	var schema int
	if err := db.QueryRowContext(ctx, `SELECT max(version) FROM schema_versions`).Scan(&schema); err != nil || schema != codeGraphSchema {
		return Artifact{}, errors.New("unsupported schema in the CodeGraph database")
	}

	remaining := MaxArtifactBytes
	nodes, err := readIndexRows(ctx, db, &remaining, `SELECT id,name,qualified_name,kind,file_path,start_line,end_line FROM nodes ORDER BY id`,
		func(rows *sql.Rows, p *Node) error {
			return rows.Scan(&p.ID, &p.Name, &p.QualifiedName, &p.Kind, &p.Path, &p.Line, &p.EndLine)
		})
	if err != nil {
		return Artifact{}, fmt.Errorf("read CodeGraph symbols: %w", err)
	}
	edges, err := readIndexRows(ctx, db, &remaining, `SELECT source,target,kind,coalesce(line,0) FROM edges ORDER BY source,target,kind,coalesce(line,0)`,
		func(rows *sql.Rows, p *Edge) error {
			return rows.Scan(&p.Source, &p.Target, &p.Kind, &p.Line)
		})
	if err != nil {
		return Artifact{}, fmt.Errorf("read CodeGraph relationships: %w", err)
	}
	coverage := Coverage{Scope: ".", Languages: append([]string{}, status.Languages...),
		Exclusions: []string{"CodeGraph language, size and exclude rules in the indexed commit", "Git symlinks, submodules and existing index data"}}
	slices.Sort(coverage.Languages)
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM files`).Scan(&coverage.Files); err != nil {
		return Artifact{}, err
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM unresolved_refs`).Scan(&coverage.Unresolved); err != nil {
		return Artifact{}, err
	}
	if coverage.Files != status.FileCount || len(nodes) != status.NodeCount || len(edges) != status.EdgeCount {
		return Artifact{}, errors.New("the normalized graph does not cover all records in the CodeGraph index")
	}
	out := Artifact{Commit: commit, Profile: profile, Coverage: coverage, Nodes: nodes, Edges: edges}
	return out, out.Validate()
}

func readIndexRows[T any](ctx context.Context, db *sql.DB, remaining *int, query string, scan func(*sql.Rows, *T) error) ([]T, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []T{}
	for rows.Next() {
		var next T
		if err := scan(rows, &next); err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return nil, err
		}
		*remaining -= len(encoded) + 1
		if *remaining <= 0 {
			return nil, errors.New("normalized code graph exceeds the Hub artifact limit")
		}
		out = append(out, next)
	}
	return out, rows.Err()
}
