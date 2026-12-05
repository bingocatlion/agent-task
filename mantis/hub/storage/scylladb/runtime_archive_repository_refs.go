// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type archiveRefVersions struct {
	Binding           storage.RuntimeRepository
	Inventory, Policy int64
}

func archiveRepositoryReceipt(coordinate string) bool {
	kind, _, _ := strings.Cut(coordinate, "/")
	return kind == storage.BranchInventoryKind || kind == storage.RefPolicyKind || kind == storage.RepositoryLinkKind
}

func projectArchiveRepositoryRefs(ctx context.Context, image *storage.RuntimeArchive, records map[string][]byte) error {
	if len(records) == 0 {
		return nil
	}
	activeAndHistoricalGrants := make(map[string]bool, len(image.Authority.Grants))
	versions := make(map[[2]string]archiveRefVersions)
	for _, grant := range image.Authority.Grants {
		activeAndHistoricalGrants[grantKey(grant.Project, grant.AgentID)] = true
	}
	for i := range image.Projects {
		project := &image.Projects[i]
		for _, repo := range project.Repositories {
			if err := ctx.Err(); err != nil {
				return err
			}
			ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: image.Tenant, Project: project.Project.ID}, RepositoryID: repo.ID}
			state, err := consumeArchiveRepositoryRefs(ref, records, activeAndHistoricalGrants)
			if err != nil {
				return err
			}
			if state.Inventory != nil || state.Policy != nil {
				project.RepositoryRefs = append(project.RepositoryRefs, state)
			}
			published := archiveRefVersions{Binding: repo}
			if state.Inventory != nil {
				published.Inventory = state.Inventory.Version
			}
			if state.Policy != nil {
				published.Policy = state.Policy.Version
			}
			versions[[2]string{ref.Project, ref.RepositoryID}] = published
		}
	}
	for _, key := range slices.Sorted(maps.Keys(records)) {
		entry, err := decodeArchiveRepositoryReceipt(key, records[key], versions)
		if err != nil {
			return err
		}
		image.RepositoryReceipts = append(image.RepositoryReceipts, entry)
	}
	return nil
}

// decodeArchiveRepositoryReceipt checks historical results against the latest catalog versions.
func decodeArchiveRepositoryReceipt(key string, body []byte, versions map[[2]string]archiveRefVersions) (storage.RuntimeArchiveReceipt, error) {
	var out storage.RuntimeArchiveReceipt
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != "receipt" || !archiveRepositoryReceipt(parts[1]) || parts[3] != "@owner" ||
		!storage.ValidRuntimeIdentifier(parts[4]) {
		return out, ErrNodeIntegrity
	}
	saved, err := decodeArchiveValue[storage.Receipt](body)
	if err != nil || !storage.ValidSHA256(saved.Fingerprint) || saved.CredentialFingerprint != "" {
		return out, ErrNodeIntegrity
	}
	if parts[1] == storage.RepositoryLinkKind {
		command := storage.CommandKey{Project: parts[2], Principal: parts[3], Kind: parts[1], RequestID: parts[4]}
		binding, err := storage.DecodeRepositoryLinkReceipt(command, saved)
		if err != nil || versions[[2]string{command.Project, binding.ID}].Binding != binding {
			return out, ErrNodeIntegrity
		}
		return storage.RuntimeArchiveReceipt{CommandKey: command, Receipt: saved}, nil
	}
	if parts[1] == storage.RefPolicyKind {
		result, err := decodeArchiveValue[storage.RefPolicyReceipt](saved.Body)
		if err != nil {
			return out, ErrNodeIntegrity
		}
		policy, err := storage.MatchRefPolicyReceipt(result, result.Repository)
		if err != nil || policy.Version > versions[[2]string{parts[2], result.Repository}].Policy {
			return out, ErrNodeIntegrity
		}
		policy.Version--
		command := storage.RefPolicyCommand{Policy: policy, RequestID: parts[4]}
		fingerprint, err := command.Fingerprint(result.Repository)
		if err != nil || fingerprint != saved.Fingerprint {
			return out, ErrNodeIntegrity
		}
		return storage.RuntimeArchiveReceipt{CommandKey: command.ReceiptKey(parts[2]), Receipt: saved}, nil
	}
	result, err := decodeArchiveValue[storage.BranchInventoryReceipt](saved.Body)
	if err != nil || !validStoredBranchInventory(result.Inventory) ||
		result.Inventory.Version > versions[[2]string{parts[2], result.Repository}].Inventory {
		return out, ErrNodeIntegrity
	}
	normalized, err := (storage.BranchInventoryCommand{ExpectedVersion: result.Inventory.Version - 1, DefaultBranch: result.Inventory.DefaultBranch,
		Branches: result.Inventory.Branches, RequestID: parts[4]}).Prepare(result.Repository)
	if err != nil || normalized.Fingerprint != saved.Fingerprint {
		return out, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: normalized.ReceiptKey(parts[2]), Receipt: saved}, nil
}

func consumeArchiveRepositoryRefs(ref storage.RuntimeRepositoryRef, records map[string][]byte,
	grants map[string]bool) (storage.RuntimeArchiveRepositoryRefs, error) {
	out := storage.RuntimeArchiveRepositoryRefs{RepositoryID: ref.RepositoryID}
	key := branchInventoryKey(ref)
	if body, found := records[key]; found {
		inventory, err := decodeArchiveValue[storage.RuntimeBranchInventory](body)
		if err != nil || !validStoredBranchInventory(inventory) {
			return out, ErrNodeIntegrity
		}
		out.Inventory = &inventory
		delete(records, key)
	}
	key = refPolicyKey(ref)
	body, found := records[key]
	if !found {
		return out, nil
	}
	header, err := decodeArchiveValue[runtimeRefPolicyRecord](body)
	if err != nil || !validStoredRefPolicy(header) {
		return out, ErrNodeIntegrity
	}
	policy := storage.RuntimeRefPolicy{Mode: header.Mode, Version: header.Version, Grants: make(map[string][]string, len(header.Agents))}
	for _, agent := range header.Agents {
		grant := refGrantKey(ref, agent)
		names, err := decodeArchiveValue[[]string](records[grant])
		if err != nil || !grants[grantKey(ref.Project, agent)] || !validStoredRefGrant(names) {
			return out, ErrNodeIntegrity
		}
		policy.Grants[agent] = names
		delete(records, grant)
	}
	out.Policy = &policy
	delete(records, key)
	return out, nil
}
