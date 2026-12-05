// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"

	"mantis.local/mantis/codeindex"
)

type GraphBuildInput struct {
	RepositoryRef
	Branch         string `json:"branch,omitempty"`
	ExpectedCommit string `json:"expected_commit,omitempty"`
	RequestID      string `json:"request_id,omitempty" db:"-" bson:"-"`
	codeindex.Profile
}

type GraphBuildFailure struct {
	Code      string `json:"code"`
	RequestID string `json:"request_id,omitempty"`
}

type GraphBuild struct {
	GraphBuildInput
	ID          string `json:"id"`
	Commit      string `json:"commit"`
	State       string `json:"state"`
	SnapshotID  string `json:"snapshot_id,omitempty"`
	FailureCode string `json:"failure_code,omitempty"`
}

type GraphSnapshot struct {
	ID     string `json:"id"`
	Commit string `json:"commit"`
	codeindex.Profile
	ContentSHA256 string             `json:"content_sha256"`
	ContentBytes  int64              `json:"content_bytes"`
	Coverage      codeindex.Coverage `json:"coverage"`
	CreatedAt     time.Time          `json:"created_at"`
}

type GraphStatusInput struct {
	RepositoryRef
	Branch string `json:"branch,omitempty"`
}

type GraphStatus struct {
	RepositoryRef
	Branch           string         `json:"branch"`
	InventoryVersion int64          `json:"inventory_version"`
	RemoteHead       string         `json:"remote_head,omitempty"`
	State            string         `json:"state"`
	Stale            bool           `json:"stale"`
	Snapshot         *GraphSnapshot `json:"snapshot,omitempty"`
	FailureCode      string         `json:"failure_code,omitempty"`
}

type GraphPublication struct {
	Snapshot GraphSnapshot `json:"snapshot"`
	Current  bool          `json:"current_for_branch"`
}

type RuntimeGraphArtifact struct {
	Digest    string
	Body      []byte
	Coverage  codeindex.Coverage
	RequestID string
}

// RuntimeGraphBuilds reserves observed commits and records each build's lifecycle.
type RuntimeGraphBuilds interface {
	PrepareRuntimeGraph(ctx context.Context, ref RuntimeRepositoryRef, credential string, in GraphBuildInput) (GraphBuild, error)
	ReadRuntimeGraphBuild(ctx context.Context, ref RuntimeRepositoryRef, credential, id string) (GraphBuild, error)
	FailRuntimeGraph(ctx context.Context, ref RuntimeRepositoryRef, credential, id string, in GraphBuildFailure) (GraphBuild, error)
}

type RuntimeGraphCatalog interface {
	RuntimeGraphBuilds
	PublishRuntimeGraph(ctx context.Context, ref RuntimeRepositoryRef, credential string, build GraphBuild, artifact RuntimeGraphArtifact) (GraphPublication, error)
	RuntimeGraphStatus(ctx context.Context, ref RuntimeRepositoryRef, credential, branch, commit string) (GraphStatus, error)
	RuntimeGraphArtifact(ctx context.Context, ref RuntimeRepositoryRef, credential string, status GraphStatus) ([]byte, error)
	CheckRuntimeGraphAccess(ctx context.Context, ref RuntimeRepositoryRef, credential string, status GraphStatus) error
}
