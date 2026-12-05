// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type cutoverGraphCoordinate struct {
	ref    storage.RuntimeRepositoryRef
	digest string
}

func (s *Schema) stageCutoverGraphs(ctx context.Context, tx pgx.Tx, tenant string,
	open func(context.Context) (storage.CutoverGraphs, error), copied map[string]int64, augment bool,
	objects map[cutoverGraphCoordinate]runtimeGraphObject) (bool, error) {
	const snapshots = "repository_graph_snapshots"
	existing := copied[snapshots] > 0
	if !existing && open == nil {
		return false, nil
	}
	if err := s.requireGraphBlobs(); err != nil {
		return false, err
	}
	if err := lockGraphUse(ctx, tx); err != nil {
		return false, err
	}
	if existing {
		return false, nil
	}
	rows, err := open(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	protected := []string{snapshots, "plan_content_keys"}
	if augment {
		for _, table := range protected {
			if err := toggleCutoverTrigger(ctx, tx, table, stagedWriteFence, false); err != nil {
				return false, err
			}
		}
	}
	count, err := s.copyCutoverGraphs(ctx, tx, tenant, rows, objects)
	if err != nil {
		return false, fmt.Errorf("copy protected graph snapshots: %w", cutoverDatabaseError(err))
	}
	if augment {
		for _, table := range protected {
			if err := toggleCutoverTrigger(ctx, tx, table, stagedWriteFence, true); err != nil {
				return false, err
			}
		}
	}
	copied[snapshots] = count
	return true, nil
}

func (s *Schema) copyCutoverGraphs(ctx context.Context, tx pgx.Tx, tenant string, rows storage.CutoverGraphs,
	objects map[cutoverGraphCoordinate]runtimeGraphObject) (int64, error) {
	var count int64
	var keys runtimePlanKeys
	for rows.Next() {
		graph, err := rows.Graph(ctx)
		if err != nil {
			return count, err
		}
		ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: graph.Project}, RepositoryID: graph.RepositoryID}
		if keys.keyring == nil || keys.project != graph.Project {
			keys, err = s.runtimeGraphKeys(ctx, tx, ref.ProjectKey, true)
		}
		if err == nil {
			err = s.insertCutoverGraph(ctx, tx, ref, keys, graph, objects)
		}
		clear(graph.Body)
		if err != nil {
			return count, err
		}
		count++
	}
	return count, errors.Join(rows.Err(), rows.Close())
}

func (s *Schema) insertCutoverGraph(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, keys runtimePlanKeys,
	graph storage.CutoverGraph, objects map[cutoverGraphCoordinate]runtimeGraphObject) error {
	coordinate := cutoverGraphCoordinate{ref: ref, digest: graph.ContentSHA256}
	object, exists := objects[coordinate]
	if !exists {
		var err error
		object, err = s.writeRuntimeGraphBlob(ctx, ref, keys, storage.RuntimeGraphArtifact{Digest: graph.ContentSHA256, Body: graph.Body})
		if object.digest != "" {
			objects[coordinate] = object
		}
		if err != nil {
			return err
		}
	}
	return insertRuntimeGraphSnapshot(ctx, tx, ref, graph.GraphSnapshot, object)
}

func (s *Schema) discardCutoverGraphObjects(ctx context.Context, objects map[cutoverGraphCoordinate]runtimeGraphObject) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var result error
	for coordinate, object := range objects {
		result = errors.Join(result, s.graphBlobs.Remove(cleanup, runtimeGraphDirectory(coordinate.ref), object.digest))
	}
	return result
}

func (s *Schema) verifyCutoverGraphObjects(ctx context.Context, tx pgx.Tx, schemaVersion int, keys cutoverTargetKeys) error {
	files, err := graphSnapshotMembersWithProjects(ctx, tx, schemaVersion)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return errors.New("the staged graph snapshot references are missing")
	}
	return s.verifyCutoverGraphMembers(ctx, files, keys)
}

func (s *Schema) verifyCutoverGraphMembers(ctx context.Context, files []graphSnapshotMember, keys cutoverTargetKeys) error {
	for _, file := range files {
		object, err := s.OpenSnapshotGraph(ctx, file.SnapshotFile)
		if err != nil {
			return err
		}
		digest := sha256.New()
		reader := io.TeeReader(io.LimitReader(object, file.Size+1), digest)
		header, err := io.ReadAll(io.LimitReader(reader, int64(storage.ContentEnvelopeHeaderLimit)))
		if err != nil {
			return errors.Join(err, object.Close())
		}
		size, err := io.Copy(io.Discard, reader)
		if err := errors.Join(err, object.Close()); err != nil {
			return err
		}
		if int64(len(header))+size != file.Size || hex.EncodeToString(digest.Sum(nil)) != file.SHA256 {
			return errors.New("a staged graph object does not match its checksum")
		}
		if err := keys.verifyHeader(file.project, header); err != nil {
			return err
		}
	}
	return nil
}
