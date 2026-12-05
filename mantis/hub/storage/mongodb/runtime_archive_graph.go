// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

type mongoArchiveGraphs struct {
	builds    map[graphBuildID]graphBuildDocument
	targets   map[graphTargetID]graphTarget
	snapshots map[graphSnapshotID]graphSnapshotDocument
	keys      map[contentKeyID]contentKeyDocument
	receipts  map[receiptID]taskResultReceipt
}

func newMongoGraphArchive() mongoArchiveGraphs {
	return mongoArchiveGraphs{
		builds: make(map[graphBuildID]graphBuildDocument), targets: make(map[graphTargetID]graphTarget),
		snapshots: make(map[graphSnapshotID]graphSnapshotDocument), keys: make(map[contentKeyID]contentKeyDocument),
		receipts: make(map[receiptID]taskResultReceipt),
	}
}

func (archive RuntimeArchive) GraphCounts() (builds, targets, snapshots, keys int) {
	for _, project := range archive.Projects {
		builds += len(project.GraphBuilds)
		targets += len(project.GraphTargets)
	}
	return builds, targets, len(archive.graphSnapshots), len(archive.graphKeys)
}

func (rows *mongoArchiveRows) projectGraphs(ctx context.Context, image *RuntimeArchive) error {
	graphs := rows.graphArchive
	projects := make(map[string]*RuntimeArchiveProject, len(image.Projects))
	snapshotProjects := make(map[projectID]bool)
	sources := make(map[graphSnapshotID]map[string]bool)
	for i := range image.Projects {
		project := &image.Projects[i]
		projects[project.Project.ID] = project
	}
	for id, row := range graphs.builds {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, found := rows.repositories[id.Repository]; !found || !identifier.MatchString(id.Build) ||
			!storage.ValidRepositoryBranch(row.Branch) || !storage.ValidRepositoryCommit(row.Commit) ||
			!validGraphProfile(row.Profile) || !row.validState() || row.Created.IsZero() {
			return errors.New("MongoDB archive graph build has invalid scope, coordinates or state")
		}
		if row.State == "ready" {
			snapshot := graphSnapshotID{Repository: id.Repository, Snapshot: row.SnapshotID}
			if _, found := graphs.snapshots[snapshot]; !found {
				return errors.New("MongoDB archive ready graph build points to a missing snapshot")
			}
			if sources[snapshot] == nil {
				sources[snapshot] = make(map[string]bool)
			}
			sources[snapshot][row.Branch] = true
		}
		project := projects[id.Repository.Scope.Project]
		project.GraphBuilds = append(project.GraphBuilds, storage.RuntimeArchiveGraphBuild{GraphBuild: row.runtimeBuild(), CreatedAt: row.Created.UTC()})
	}
	for id, row := range graphs.targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		build, found := graphs.builds[graphBuildID{Repository: id.Repository, Build: row.Desired}]
		inventory := rows.branchInventories[id.Repository]
		if !found || id.Branch != build.Branch || !slices.ContainsFunc(inventory.Branches, func(branch storage.RepositoryBranch) bool {
			return branch.Name == id.Branch
		}) {
			return errors.New("MongoDB archive graph target has invalid branch or desired build")
		}
		current := graphSnapshotID{Repository: id.Repository, Snapshot: row.Current}
		if row.Current != "" && !sources[current][id.Branch] {
			return errors.New("MongoDB archive graph target points to a snapshot from a different branch")
		}
		project := projects[id.Repository.Scope.Project]
		project.GraphTargets = append(project.GraphTargets, storage.RuntimeArchiveGraphTarget{RepositoryID: id.Repository.Repo,
			Branch: id.Branch, DesiredBuildID: row.Desired, CurrentSnapshotID: row.Current})
	}
	for _, row := range graphs.snapshots {
		if err := ctx.Err(); err != nil {
			return err
		}
		scope := row.ID.Repository.Scope
		key, found := graphs.keys[contentKeyID{Project: scope, KeyID: row.Object.KeyID}]
		if !found || len(key.Tag) != sha256.Size || len(sources[row.ID]) == 0 ||
			!archiveDigest(row.Value.ContentSHA256) || !archiveDigest(row.Object.Digest) {
			return errors.New("MongoDB archive graph snapshot has no original build or encryption key")
		}
		snapshotProjects[scope] = true
		row.Value.CreatedAt = row.Value.CreatedAt.UTC()
		image.graphSnapshots = append(image.graphSnapshots, row)
	}
	for id, row := range graphs.keys {
		if !snapshotProjects[id.Project] || !identifier.MatchString(id.KeyID) || len(row.Tag) != sha256.Size {
			return errors.New("MongoDB archive graph key has invalid project scope or tag")
		}
	}
	image.graphKeys = graphs.keys
	slices.SortFunc(image.graphSnapshots, func(a, b graphSnapshotDocument) int {
		return cmp.Or(cmp.Compare(a.ID.Repository.Scope.Project, b.ID.Repository.Scope.Project),
			cmp.Compare(a.ID.Repository.Repo, b.ID.Repository.Repo), cmp.Compare(a.ID.Snapshot, b.ID.Snapshot))
	})
	for _, id := range slices.SortedFunc(maps.Keys(graphs.receipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		receipt, err := graphs.commandReceipt(id)
		if err != nil {
			return err
		}
		image.RepositoryReceipts = append(image.RepositoryReceipts, receipt)
	}
	return nil
}

func (graphs mongoArchiveGraphs) commandReceipt(id receiptID) (storage.RuntimeArchiveReceipt, error) {
	var empty storage.RuntimeArchiveReceipt
	row := graphs.receipts[id]
	if storage.IsGraphBuildReceipt(id.Kind) {
		if row.Count != 1 {
			return empty, errors.New("invalid archived MongoDB graph build receipt count")
		}
		command := storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
		receipt := storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}
		build, err := storage.DecodeGraphBuildReceipt(command, receipt)
		if err != nil {
			return empty, err
		}
		repo := repositoryID{Scope: id.Scope, Repo: build.RepositoryID}
		current, exists := graphs.builds[graphBuildID{Repository: repo, Build: build.ID}]
		if !exists || !current.runtimeBuild().SameBuildCoordinates(build) {
			return empty, errors.New("MongoDB graph build receipt does not match its original build")
		}
		return storage.RuntimeArchiveReceipt{CommandKey: command, Receipt: receipt}, nil
	}
	var saved storage.GraphPublicationReceipt
	if row.Count != 1 || row.CredentialFingerprint != "" || json.Unmarshal(row.Body, &saved) != nil {
		return empty, errors.New("MongoDB archive graph publication receipt has invalid response")
	}
	repo := repositoryID{Scope: id.Scope, Repo: saved.Repository}
	request, err := storage.NewGraphPublicationRequest(publicRepositoryRef(repo), saved.Build, saved.Result.Snapshot.ContentSHA256, id.Request)
	if err != nil || id.Request == "" || id != projectCommandReceiptID(id.Scope, request.Key) || row.Fingerprint != request.Fingerprint {
		return empty, errors.New("MongoDB archive graph publication receipt has invalid request")
	}
	build := graphs.builds[graphBuildID{Repository: repo, Build: saved.Build}]
	result, err := request.Result(saved)
	known, exists := graphs.snapshots[graphSnapshotID{Repository: repo, Snapshot: result.Snapshot.ID}]
	known.Value.CreatedAt = known.Value.CreatedAt.UTC()
	result.Snapshot.CreatedAt = receiptTimeAtStoredPrecision(known.Value.CreatedAt, result.Snapshot.CreatedAt)
	if err != nil || build.State != "ready" || build.SnapshotID != result.Snapshot.ID || !exists ||
		!reflect.DeepEqual(known.Value, result.Snapshot) {
		return empty, errors.New("MongoDB archive graph publication receipt does not match its original build and snapshot")
	}
	return storage.RuntimeArchiveReceipt{CommandKey: request.Key, Receipt: storage.Receipt{
		Fingerprint: row.Fingerprint, Body: row.Body}}, nil
}

type mongoArchiveGraphStream struct {
	snapshots []graphSnapshotDocument
	keys      *storage.ContentKeyring
	open      func(context.Context, storage.SnapshotFile) (io.ReadCloser, error)
	pos       int
}

func (s *mongoArchiveGraphStream) Next() bool {
	if s.pos == len(s.snapshots) {
		return false
	}
	s.pos++
	return true
}

func (s *mongoArchiveGraphStream) Graph(ctx context.Context) (storage.CutoverGraph, error) {
	var empty storage.CutoverGraph
	row := s.snapshots[s.pos-1]
	file, err := s.open(ctx, snapshotGraphFile(row))
	if err != nil {
		return empty, err
	}
	sealed, err := readVerifiedGraphEnvelope(file, row.Object)
	if err != nil {
		return empty, err
	}
	source := Store{contentKeys: s.keys}
	body, err := source.decryptGraphEnvelope(row, sealed)
	if err != nil {
		return empty, err
	}
	var artifact codeindex.Artifact
	if json.Unmarshal(body, &artifact) != nil || artifact.Validate() != nil ||
		artifact.Commit != row.Value.Commit || artifact.Profile != row.Value.Profile ||
		!reflect.DeepEqual(artifact.Coverage, row.Value.Coverage) {
		clear(body)
		return empty, errors.New("MongoDB archive graph artifact does not match its published snapshot")
	}
	return storage.CutoverGraph{RepositoryRef: publicRepositoryRef(row.ID.Repository), GraphSnapshot: row.Value, Body: body}, nil
}

func (s *mongoArchiveGraphStream) Close() error { return nil }
func (s *mongoArchiveGraphStream) Err() error   { return nil }
