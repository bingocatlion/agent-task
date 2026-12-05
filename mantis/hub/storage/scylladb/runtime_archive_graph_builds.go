// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func projectArchiveGraphs(ctx context.Context, image *storage.RuntimeArchive, records, receipts map[string][]byte,
	verified verifiedTenantArchive, keys *storage.ContentKeyring) error {
	if len(records) == 0 && len(receipts) == 0 && len(verified.graphs.Tags) == 0 && len(verified.objects) == 0 {
		return nil
	}
	repositories := make(map[storage.RuntimeRepositoryRef]*storage.RuntimeArchiveProject)
	inventories := make(map[storage.RuntimeRepositoryRef]storage.RuntimeBranchInventory)
	projects := make(map[string]bool, len(image.Projects))
	for i := range image.Projects {
		project := &image.Projects[i]
		projects[project.Project.ID] = true
		key := storage.ProjectKey{Tenant: image.Tenant, Project: project.Project.ID}
		for _, repo := range project.Repositories {
			repositories[storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo.ID}] = project
		}
		for _, refs := range project.RepositoryRefs {
			if refs.Inventory != nil {
				inventories[storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: refs.RepositoryID}] = *refs.Inventory
			}
		}
	}
	for project := range verified.graphs.Tags {
		if !projects[project] {
			return ErrNodeIntegrity
		}
	}
	snapshots := make(map[string]runtimeGraphSnapshot, len(verified.graphs.Refs))
	commits := make(map[string][]string)
	for _, entry := range verified.graphs.Refs {
		if repositories[entry.Ref] == nil {
			return ErrNodeIntegrity
		}
		snapshots[entry.key()] = entry.Snapshot
		key := graphCommitKey(entry.Ref, entry.Snapshot.Commit)
		commits[key] = append(commits[key], entry.Snapshot.ID)
	}
	sources := make(map[string]map[string]bool)
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		projectID, coordinate, _ := strings.Cut(coordinate, "/")
		repositoryID, id, _ := strings.Cut(coordinate, "/")
		ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: image.Tenant, Project: projectID}, RepositoryID: repositoryID}
		project := repositories[ref]
		if project == nil {
			return ErrNodeIntegrity
		}
		switch family {
		case graphBuildFamily:
			row, err := decodeArchiveValue[runtimeGraphBuildRecord](records[key])
			if err != nil || row.ID != id || !validStoredGraphBuild(ref, row) {
				return ErrNodeIntegrity
			}
			if row.State == "ready" {
				snapshotKey := graphSnapshotKey(ref, row.SnapshotID)
				snapshot, found := snapshots[snapshotKey]
				if !found || snapshot.Commit != row.Commit || snapshot.Profile != row.Profile {
					return ErrNodeIntegrity
				}
				if sources[snapshotKey] == nil {
					sources[snapshotKey] = make(map[string]bool)
				}
				sources[snapshotKey][row.Branch] = true
			}
			project.GraphBuilds = append(project.GraphBuilds, storage.RuntimeArchiveGraphBuild{GraphBuild: row.GraphBuild, CreatedAt: row.CreatedAt})
		case graphTargetFamily:
			target, err := readArchiveGraphTarget(ref, key, records, inventories[ref], snapshots)
			if err != nil {
				return err
			}
			project.GraphTargets = append(project.GraphTargets, target)
		case graphCommitFamily:
			ids, err := decodeArchiveValue[[]string](records[key])
			expected := commits[key]
			slices.Sort(expected)
			if err != nil || len(expected) == 0 || !slices.Equal(ids, expected) {
				return ErrNodeIntegrity
			}
			delete(commits, key)
		}
	}
	if len(commits) != 0 {
		return ErrNodeIntegrity
	}
	for key, snapshot := range snapshots {
		if !slices.Equal(snapshot.Sources, slices.Sorted(maps.Keys(sources[key]))) {
			return ErrNodeIntegrity
		}
	}
	for _, key := range slices.Sorted(maps.Keys(receipts)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		receipt, err := decodeArchiveGraphReceipt(image.Tenant, key, receipts[key], records, snapshots)
		if err != nil {
			return err
		}
		image.RepositoryReceipts = append(image.RepositoryReceipts, receipt)
	}
	if len(verified.objects) > 0 {
		graphs, objects := verified.graphs, verified.objects
		image.OpenGraphs = func(ctx context.Context) (storage.CutoverGraphs, error) {
			if keys == nil {
				return nil, errors.New("the original ScyllaDB graph content keyring is required to stage this archive")
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &archiveGraphStream{graphs: graphs, objects: objects, keys: keys}, nil
		}
	}
	return nil
}

func archiveGraphReceipt(coordinate string) bool {
	kind, _, _ := strings.Cut(coordinate, "/")
	return kind == storage.GraphPublicationKind || storage.IsGraphBuildReceipt(kind)
}

func decodeArchiveGraphReceipt(tenant, key string, raw []byte, records map[string][]byte,
	snapshots map[string]runtimeGraphSnapshot) (storage.RuntimeArchiveReceipt, error) {
	var empty storage.RuntimeArchiveReceipt
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != "receipt" || !archiveGraphReceipt(parts[1]) ||
		!storage.ValidRuntimeIdentifier(parts[2]) || parts[3] != "@owner" || !storage.ValidRuntimeIdentifier(parts[4]) {
		return empty, ErrNodeIntegrity
	}
	saved, err := decodeArchiveValue[storage.Receipt](raw)
	if err != nil || saved.CredentialFingerprint != "" {
		return empty, ErrNodeIntegrity
	}
	if storage.IsGraphBuildReceipt(parts[1]) {
		command := storage.CommandKey{Project: parts[2], Principal: parts[3], Kind: parts[1], RequestID: parts[4]}
		build, err := storage.DecodeGraphBuildReceipt(command, saved)
		if err != nil {
			return empty, ErrNodeIntegrity
		}
		ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: build.Project}, RepositoryID: build.RepositoryID}
		row, err := decodeArchiveValue[runtimeGraphBuildRecord](records[graphBuildKey(ref, build.ID)])
		if err != nil || !row.SameBuildCoordinates(build) {
			return empty, ErrNodeIntegrity
		}
		return storage.RuntimeArchiveReceipt{CommandKey: command, Receipt: saved}, nil
	}
	receipt, err := decodeArchiveValue[storage.GraphPublicationReceipt](saved.Body)
	if err != nil {
		return empty, ErrNodeIntegrity
	}
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: parts[2]}, RepositoryID: receipt.Repository}
	request, err := storage.NewGraphPublicationRequest(graphRepositoryRef(ref), receipt.Build, receipt.Result.Snapshot.ContentSHA256, parts[4])
	if err != nil || request.Fingerprint != saved.Fingerprint {
		return empty, ErrNodeIntegrity
	}
	result, err := request.Result(receipt)
	if err != nil {
		return empty, ErrNodeIntegrity
	}
	build, err := decodeArchiveValue[runtimeGraphBuildRecord](records[graphBuildKey(ref, receipt.Build)])
	if err != nil || build.ID != receipt.Build || build.State != "ready" || build.SnapshotID != result.Snapshot.ID {
		return empty, ErrNodeIntegrity
	}
	snapshot, found := snapshots[graphSnapshotKey(ref, result.Snapshot.ID)]
	if !found || !reflect.DeepEqual(result.Snapshot, snapshot.GraphSnapshot) {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: request.Key, Receipt: saved}, nil
}

func readArchiveGraphTarget(ref storage.RuntimeRepositoryRef, key string, records map[string][]byte,
	inventory storage.RuntimeBranchInventory, snapshots map[string]runtimeGraphSnapshot) (storage.RuntimeArchiveGraphTarget, error) {
	var empty storage.RuntimeArchiveGraphTarget
	target, err := decodeArchiveValue[runtimeGraphTarget](records[key])
	if err != nil || key != graphTargetKey(ref, target.Branch) || graphBranchHead(inventory, target.Branch) == "" {
		return empty, ErrNodeIntegrity
	}
	row, err := decodeArchiveValue[runtimeGraphBuildRecord](records[graphBuildKey(ref, target.Desired)])
	if err != nil || row.ID != target.Desired || row.Branch != target.Branch || !validStoredGraphBuild(ref, row) {
		return empty, ErrNodeIntegrity
	}
	if target.Current != "" && !slices.Contains(snapshots[graphSnapshotKey(ref, target.Current)].Sources, target.Branch) {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveGraphTarget{RepositoryID: ref.RepositoryID, Branch: target.Branch,
		DesiredBuildID: row.ID, CurrentSnapshotID: target.Current}, nil
}

type archiveGraphStream struct {
	graphs  archiveGraphs
	objects []TenantArchiveGraphObject
	keys    *storage.ContentKeyring
	index   int
}

func (s *archiveGraphStream) Next() bool {
	if s.index >= len(s.objects) {
		return false
	}
	s.index++
	return true
}

func (s *archiveGraphStream) Graph(ctx context.Context) (storage.CutoverGraph, error) {
	var empty storage.CutoverGraph
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	ref := s.graphs.Refs[s.index-1]
	if err := verifyArchiveGraphKey(s.keys, s.graphs, ref); err != nil {
		return empty, err
	}
	body, err := decryptGraphEnvelope(s.keys, ref.Ref, ref.Snapshot, s.objects[s.index-1].Envelope)
	if err != nil {
		return empty, err
	}
	return storage.CutoverGraph{RepositoryRef: graphRepositoryRef(ref.Ref), GraphSnapshot: ref.Snapshot.GraphSnapshot, Body: body}, nil
}

func (*archiveGraphStream) Err() error   { return nil }
func (*archiveGraphStream) Close() error { return nil }
