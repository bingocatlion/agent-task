// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) prepareMongoReturnGraphObjects(ctx context.Context, tenant string, open func(context.Context) (storage.CutoverGraphs, error),
	rows *mongoReturnGraphRows, write bool) (err error) {
	if open == nil {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return graph stream is missing.")
	}
	stream, err := open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, stream.Close()) }()
	for stream.Next() {
		graph, err := stream.Graph(ctx)
		if err == nil {
			err = s.prepareMongoReturnGraphObject(ctx, tenant, graph, rows, write)
		}
		clear(graph.Body)
		if err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return err
	}
	if len(rows.archive.snapshots) != len(rows.sources) {
		return fault("SOURCE_MISMATCH", "A ready PostgreSQL return graph build is missing its snapshot.")
	}
	return nil
}

func (s *Store) prepareMongoReturnGraphObject(ctx context.Context, tenant string, graph storage.CutoverGraph, rows *mongoReturnGraphRows, write bool) error {
	repo := repositoryID{Scope: projectID{Tenant: tenant, Project: graph.Project}, Repo: graph.RepositoryID}
	id := graphSnapshotID{Repository: repo, Snapshot: graph.ID}
	if _, duplicate := rows.archive.snapshots[id]; duplicate || len(rows.sources[id]) == 0 || !validMongoReturnGraph(id, graph) {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return graph object has invalid snapshot metadata or artifact content.")
	}
	value := graph.GraphSnapshot
	value.CreatedAt = value.CreatedAt.UTC()
	row := graphSnapshotDocument{ID: id, Value: value}
	if write {
		var err error
		row.Object, err = s.putGraphBlob(ctx, id, storage.RuntimeGraphArtifact{Digest: value.ContentSHA256, Body: graph.Body})
		if err != nil {
			return err
		}
	} else {
		actual, err := s.readGraphSnapshot(ctx, id)
		if err != nil || !reflect.DeepEqual(actual.Value, value) {
			return mongoReturnCoreMismatch(graphSnapshotCollection)
		}
		row.Object = actual.Object
		body, err := s.openGraphBlob(ctx, row)
		clear(body)
		if err != nil {
			return mongoReturnCoreMismatch(graphSnapshotCollection)
		}
	}
	if err := validateGraphSnapshot(id, row); err != nil {
		return err
	}
	key := contentKeyID{Project: repo.Scope, KeyID: row.Object.KeyID}
	if _, known := rows.archive.keys[key]; !known {
		tag, err := s.contentKeys.VerificationTag(key.KeyID, graphContentNamespace(key.Project)+"\x00"+key.Project.Project)
		if err != nil {
			return err
		}
		keyRow := contentKeyDocument{ID: key, Tag: tag}
		rows.archive.keys[key] = keyRow
		rows.documents[graphKeyCollection] = append(rows.documents[graphKeyCollection], keyRow)
	}
	rows.archive.snapshots[id] = row
	rows.documents[graphSnapshotCollection] = append(rows.documents[graphSnapshotCollection], row)
	return nil
}

func validMongoReturnGraph(id graphSnapshotID, graph storage.CutoverGraph) bool {
	var artifact codeindex.Artifact
	return storage.ValidRepositoryCommit(graph.Commit) && validGraphProfile(graph.Profile) && !graph.CreatedAt.IsZero() &&
		graphSnapshotKey(id.Repository, graph.Commit, graph.Profile) == id && graph.ContentBytes == int64(len(graph.Body)) &&
		len(graph.Body) <= codeindex.MaxArtifactBytes && bytesDigest(graph.Body) == graph.ContentSHA256 &&
		json.Unmarshal(graph.Body, &artifact) == nil && artifact.Validate() == nil && artifact.Commit == graph.Commit &&
		artifact.Profile == graph.Profile && reflect.DeepEqual(artifact.Coverage, graph.Coverage)
}
