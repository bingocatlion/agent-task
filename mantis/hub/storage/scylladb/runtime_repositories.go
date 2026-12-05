// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

// repositoryCoordinateFamily groups lookups by canonical remote and OpenSpec root.
const repositoryCoordinateFamily = "repository-coordinate"

var _ storage.RuntimeRepositoryCatalog = (*TenantStore)(nil)

// repositoryCoordinateKey identifies a binding independently of its display ID.
func repositoryCoordinateKey(binding storage.RuntimeRepository) string {
	return repositoryCoordinateFamily + "/" + binding.Project + "/" + contentRef([]byte(binding.Remote+"\x00"+binding.OpenSpecRoot))
}

func repositoryKey(project, id string) string { return "repository/" + project + "/" + id }

func readRuntimeRepository(ctx context.Context, snap Snapshot, project, id string) (storage.RuntimeRepository, bool, error) {
	binding, found, err := record[storage.RuntimeRepository](ctx, snap, repositoryKey(project, id))
	if err == nil && found && (binding.ID != id || binding.Project != project || !repoidentity.OpenSpecRoot(binding.OpenSpecRoot)) {
		return storage.RuntimeRepository{}, false, ErrNodeIntegrity
	}
	return binding, found, err
}

func (s *TenantStore) LinkRuntimeRepository(ctx context.Context, key storage.ProjectKey, credential string, binding storage.RuntimeRepository) (storage.RuntimeRepository, error) {
	return s.ApplyRuntimeRepositoryLink(ctx, key, credential, storage.RepositoryLinkCommand{Binding: binding})
}

func (s *TenantStore) ApplyRuntimeRepositoryLink(ctx context.Context, key storage.ProjectKey, credential string, cmd storage.RepositoryLinkCommand) (storage.RuntimeRepository, error) {
	var empty storage.RuntimeRepository
	binding := cmd.Binding
	if !validProject(key) || binding.Project != key.Project || !storage.ValidRuntimeIdentifier(binding.ID) || !repoidentity.OpenSpecRoot(binding.OpenSpecRoot) {
		return empty, runtimeFault("VALIDATION", "Supply valid repository binding coordinates.")
	}
	// The catalog receives a canonical identity, which can represent either Git transport.
	https, _ := repoidentity.Remote("https://" + binding.Remote + ".git")
	ssh, _ := repoidentity.Remote("ssh://" + binding.Remote + ".git")
	if binding.Remote == "" || (https != binding.Remote && ssh != binding.Remote) {
		return empty, runtimeFault("VALIDATION", "Supply a canonical repository remote.")
	}
	out, err := runRuntimeReceiptCommand(ctx, s, key.Tenant, cmd.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.RuntimeRepository, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return empty, err
		}
		return cmd.Record(ctx, receipts, func() (storage.RuntimeRepository, error) {
			return tx.linkRuntimeRepository(ctx, project, cmd)
		})
	})
	if errors.Is(err, ErrCommitUnknown) {
		if cmd.RequestID != "" {
			return empty, runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
		}
		return empty, runtimeFault("COMMIT_UNKNOWN", "Retry the same repository coordinates to recover the binding.")
	}
	return out, err
}

func (tx *runtimeMutation) linkRuntimeRepository(ctx context.Context, project runtimeProject, cmd storage.RepositoryLinkCommand) (storage.RuntimeRepository, error) {
	var empty storage.RuntimeRepository
	binding := cmd.Binding
	coordinate := repositoryCoordinateKey(binding)
	id, indexed, err := record[string](ctx, tx.snapshot, coordinate)
	if err != nil {
		return empty, err
	}
	if indexed {
		prior, found, err := readRuntimeRepository(ctx, tx.snapshot, project.ID, id)
		if err == nil && (!found || prior.Remote != binding.Remote || prior.OpenSpecRoot != binding.OpenSpecRoot) {
			err = ErrNodeIntegrity
		}
		return prior, err
	}
	if _, found, err := readRuntimeRepository(ctx, tx.snapshot, project.ID, binding.ID); err != nil {
		return empty, err
	} else if found {
		return empty, runtimeFault("CONFLICT", "Repository binding ID is already in use.")
	}
	project.Repositories = append(project.Repositories, binding.ID)
	if err := tx.put(repositoryKey(project.ID, binding.ID), binding); err != nil {
		return empty, err
	}
	if err := tx.put(coordinate, binding.ID); err != nil {
		return empty, err
	}
	if cmd.RequestID != "" {
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "repository_linked", At: tx.snapshot.observedTime()}); err != nil {
			return empty, err
		}
	}
	return binding, tx.put("project/"+project.ID, project)
}

func (s *TenantStore) ListRuntimeRepositories(ctx context.Context, key storage.ProjectKey, credential, id string) (_ []storage.RuntimeRepository, resultErr error) {
	if !validProject(key) || (id != "" && !storage.ValidRuntimeIdentifier(id)) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	snap, project, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	ids := slices.Clone(project.Repositories)
	if id != "" {
		if !slices.Contains(ids, id) {
			return nil, nil
		}
		ids = []string{id}
	}
	slices.Sort(ids)
	out := make([]storage.RuntimeRepository, 0, len(ids))
	for _, entry := range ids {
		binding, found, err := readRuntimeRepository(ctx, snap, key.Project, entry)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, ErrNodeIntegrity
		}
		out = append(out, binding)
	}
	return out, nil
}
