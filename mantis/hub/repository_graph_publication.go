package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type GraphArtifactInput struct {
	ContentSHA256 string          `json:"content_sha256"`
	Artifact      json.RawMessage `json:"artifact"`
	RequestID     string          `json:"request_id,omitempty"`
}

type GraphPublication = storage.GraphPublication

type GraphBuildFailure = storage.GraphBuildFailure

func (s *Store) ReportGraphBuildFailure(ctx context.Context, actor Actor, ref RepositoryRef, id string, in GraphBuildFailure) (GraphBuild, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphBuild{}, err
	}
	if _, err := s.GetRepository(ctx, actor, ref.Project, ref.RepositoryID); err != nil {
		return GraphBuild{}, err
	}
	if err := validateGraphFailure(in); err != nil {
		return GraphBuild{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (GraphBuild, error) {
		return in.Record(ctx, receipts, ref, id, func() (GraphBuild, error) {
			changed, err := sqlite.FailGraphBuild(ctx, tx, ref.RepositoryID, id, in.Code)
			if err != nil {
				return GraphBuild{}, err
			}
			if changed && in.RequestID != "" {
				if err := event(ctx, tx, ref.Project, "", actor.ID, storage.GraphBuildFailedEvent, "failed", s.now().UnixMilli()); err != nil {
					return GraphBuild{}, err
				}
			}
			return readGraphBuild(ctx, tx, ref, id)
		})
	})
}

func validateGraphFailure(in GraphBuildFailure) error {
	switch in.Code {
	case "indexer_failed", "invalid_artifact":
		return validateOptionalCommandRequestID(in.RequestID)
	default:
		return fault("VALIDATION", "Unknown graph build failure code.")
	}
}

func (s *Store) PublishRepositoryGraph(ctx context.Context, actor Actor, ref RepositoryRef, id string, input GraphArtifactInput) (GraphPublication, error) {
	if err := ownerOnly(actor); err != nil {
		return GraphPublication{}, err
	}
	if _, err := s.GetRepository(ctx, actor, ref.Project, ref.RepositoryID); err != nil {
		return GraphPublication{}, err
	}
	build, err := readGraphBuild(ctx, s.db, ref, id)
	if err != nil {
		return GraphPublication{}, err
	}
	artifact, err := readGraphArtifact(build, input)
	if err != nil {
		return GraphPublication{}, err
	}
	request, err := storage.NewGraphPublicationRequest(ref, id, input.ContentSHA256, input.RequestID)
	if err != nil {
		return GraphPublication{}, err
	}
	now := s.now().UnixMilli()
	return runKeyedReceiptCommand(ctx, s, actor, input.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (GraphPublication, error) {
		if saved, found, err := request.Find(ctx, receipts.Find); err != nil || found {
			return saved, err
		}
		publication, err := commitGraphArtifact(ctx, tx, ref, id, input, artifact.Coverage, now)
		if err != nil {
			return GraphPublication{}, err
		}
		if err := s.publishGraphObject(ctx, tx, ref, input); err != nil {
			return GraphPublication{}, err
		}
		if input.RequestID == "" {
			return publication, nil
		}
		if err := event(ctx, tx, ref.Project, "", actor.ID, storage.GraphPublicationEvent, "", now); err != nil {
			return GraphPublication{}, err
		}
		return publication, request.Save(ctx, receipts, publication)
	})
}

func readGraphBuild(ctx context.Context, q graphRowReader, ref RepositoryRef, id string) (GraphBuild, error) {
	build, err := sqlite.ReadGraphBuild(ctx, q, ref, id)
	if errors.Is(err, sql.ErrNoRows) {
		return GraphBuild{}, fault("NOT_FOUND", "Graph build not found in this repository.")
	}
	return build, err
}

func readGraphArtifact(build GraphBuild, input GraphArtifactInput) (codeindex.Artifact, error) {
	var artifact codeindex.Artifact
	if len(input.Artifact) > codeindex.MaxArtifactBytes {
		return artifact, fault("TOO_LARGE", "Code graph artifact exceeds the upload limit.")
	}
	if input.ContentSHA256 != graphByteDigest(input.Artifact) {
		return artifact, fault("VALIDATION", "Graph artifact SHA-256 does not match its bytes.")
	}
	dec := json.NewDecoder(bytes.NewReader(input.Artifact))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&artifact); err != nil {
		return artifact, fault("VALIDATION", "Code graph artifact does not match the Hub graph format.")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return artifact, fault("VALIDATION", "Expected exactly one graph artifact.")
	}
	if artifact.Commit != build.Commit || artifact.Profile != build.Profile {
		return artifact, fault("CONFLICT", "Graph commit and indexing profile must match the prepared build.")
	}
	if err := artifact.Validate(); err != nil {
		return artifact, fault("VALIDATION", err.Error())
	}
	return artifact, nil
}

func commitGraphArtifact(ctx context.Context, tx *sql.Tx, ref RepositoryRef, id string, input GraphArtifactInput, coverage codeindex.Coverage, now int64) (GraphPublication, error) {
	build, err := readGraphBuild(ctx, tx, ref, id)
	if err != nil {
		return GraphPublication{}, err
	}
	snapshot, err := saveGraphSnapshot(ctx, tx, build, input, coverage, now)
	if err != nil {
		return GraphPublication{}, err
	}
	if err := sqlite.ReadyGraphBuild(ctx, tx, build, snapshot.ID); err != nil {
		return GraphPublication{}, err
	}
	inventory, err := readBranchInventory(ctx, tx, ref)
	if err != nil {
		return GraphPublication{}, err
	}
	view := GraphPublication{Snapshot: snapshot}
	if observedBranchHead(inventory, build.Branch) == build.Commit {
		view.Current, err = sqlite.SetCurrentGraphSnapshot(ctx, tx, build, snapshot.ID)
		if err != nil {
			return GraphPublication{}, err
		}
	}
	return view, nil
}

func saveGraphSnapshot(ctx context.Context, tx *sql.Tx, build GraphBuild, input GraphArtifactInput, coverage codeindex.Coverage, now int64) (GraphSnapshot, error) {
	draft := GraphSnapshot{
		ID:     "graph_" + hash(build.RepositoryID+"\x00"+build.Commit+"\x00"+build.IndexerVersion+"\x00"+build.IndexConfigSHA256),
		Commit: build.Commit, Profile: build.Profile, ContentSHA256: input.ContentSHA256, ContentBytes: int64(len(input.Artifact)),
		Coverage: coverage, CreatedAt: time.UnixMilli(now).UTC(),
	}
	if err := sqlite.InsertGraphSnapshot(ctx, tx, build.RepositoryID, draft); err != nil {
		return GraphSnapshot{}, err
	}
	snapshot, err := sqlite.ReadGraphSnapshot(ctx, tx, build.RepositoryID, draft.ID)
	if err == nil && snapshot.ContentSHA256 != input.ContentSHA256 {
		err = fault("CONFLICT", "A different artifact is already published for this commit and indexing profile.")
	}
	return snapshot, err
}
