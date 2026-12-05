// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
)

const (
	GraphPrepareKind        = "prepare-graph-build"
	GraphFailureKind        = "fail-graph-build"
	GraphBuildPreparedEvent = "repository_graph_prepared"
	GraphBuildFailedEvent   = "repository_graph_failed"
)

func IsGraphBuildReceipt(kind string) bool {
	return kind == GraphPrepareKind || kind == GraphFailureKind
}

func (in GraphBuildInput) Record(ctx context.Context, receipts ReceiptWriter, apply func(GraphBuildInput) (GraphBuild, error)) (GraphBuild, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: GraphPrepareKind, RequestID: in.RequestID}
	in.RequestID = ""
	return recordGraphBuild(ctx, receipts, key, in.RepositoryRef, in, func() (GraphBuild, error) { return apply(in) })
}

func (in GraphBuildFailure) Record(ctx context.Context, receipts ReceiptWriter, ref RepositoryRef, id string, apply func() (GraphBuild, error)) (GraphBuild, error) {
	key := CommandKey{Project: ref.Project, Principal: "@owner", Kind: GraphFailureKind, RequestID: in.RequestID}
	if in.RequestID != "" && !ValidRuntimeIdentifier(id) {
		return GraphBuild{}, graphBuildRequestError()
	}
	args := struct {
		RepositoryRef
		Build string
		Code  string
	}{ref, id, in.Code}
	return recordGraphBuild(ctx, receipts, key, ref, args, apply)
}

func graphBuildRequestError() error {
	return &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project, repository, request ID and applicable graph build ID."}
}

func recordGraphBuild(ctx context.Context, receipts ReceiptWriter, key CommandKey, ref RepositoryRef, args any, apply func() (GraphBuild, error)) (GraphBuild, error) {
	if key.RequestID == "" {
		return apply()
	}
	if !ValidRuntimeIdentifier(ref.Project) || !ValidRuntimeIdentifier(ref.RepositoryID) || !ValidRuntimeIdentifier(key.RequestID) {
		return GraphBuild{}, graphBuildRequestError()
	}
	return recordCommandReceipt(ctx, key, receipts, args, ValidateGraphBuildReceipt, apply)
}

// SameBuildCoordinates compares the immutable part of a graph build with its original acknowledgment.
func (build GraphBuild) SameBuildCoordinates(prior GraphBuild) bool {
	return build.RepositoryRef == prior.RepositoryRef && build.ID == prior.ID &&
		build.Branch == prior.Branch && build.Commit == prior.Commit && build.Profile == prior.Profile
}

func ValidateGraphBuildReceipt(key CommandKey, receipt Receipt) error {
	_, err := DecodeGraphBuildReceipt(key, receipt)
	return err
}

// DecodeGraphBuildReceipt validates the historical response independently of the current branch head and build state.
func DecodeGraphBuildReceipt(key CommandKey, receipt Receipt) (GraphBuild, error) {
	invalid := errors.New("invalid graph build command receipt")
	var build GraphBuild
	if !IsGraphBuildReceipt(key.Kind) || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return build, invalid
	}
	if err := json.Unmarshal(receipt.Body, &build); err != nil {
		return build, err
	}
	if build.Project != key.Project || !ValidRuntimeIdentifier(build.RepositoryID) || !ValidRuntimeIdentifier(build.ID) ||
		!ValidRepositoryBranch(build.Branch) || !ValidRepositoryCommit(build.Commit) || !ValidRuntimeIdentifier(build.IndexerVersion) ||
		!ValidSHA256(build.IndexConfigSHA256) || build.RequestID != "" || build.ExpectedCommit != "" {
		return build, invalid
	}
	switch build.State {
	case "building":
		if key.Kind == GraphPrepareKind && build.SnapshotID == "" && build.FailureCode == "" {
			return build, nil
		}
	case "ready":
		if ValidRuntimeIdentifier(build.SnapshotID) && build.FailureCode == "" {
			return build, nil
		}
	case "failed":
		if key.Kind == GraphFailureKind && build.SnapshotID == "" && (build.FailureCode == "indexer_failed" || build.FailureCode == "invalid_artifact") {
			return build, nil
		}
	}
	return build, invalid
}
