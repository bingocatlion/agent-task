// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

// projectRepositoryRefs validates branch data and command history against the selected tenant's repositories.
func (rows *mongoArchiveRows) projectRepositoryRefs(ctx context.Context, image *RuntimeArchive) error {
	refs := make(map[repositoryID]storage.RuntimeArchiveRepositoryRefs, len(rows.branchInventories)+len(rows.refPolicies))
	for id, row := range rows.branchInventories {
		if err := ctx.Err(); err != nil {
			return err
		}
		inventory, err := runtimeBranchInventory(id, row)
		if _, known := rows.repositories[id]; err != nil || !known || !validArchiveBranchInventory(inventory) {
			return errors.New("MongoDB archive branch inventory has an invalid repository or observation")
		}
		refs[id] = storage.RuntimeArchiveRepositoryRefs{RepositoryID: id.Repo, Inventory: &inventory}
	}
	for id, row := range rows.refPolicies {
		if err := ctx.Err(); err != nil {
			return err
		}
		policy, err := rows.projectRefPolicy(row)
		if err != nil {
			return err
		}
		ref := refs[id]
		ref.RepositoryID, ref.Policy = id.Repo, &policy
		refs[id] = ref
	}
	for i := range image.Projects {
		project := &image.Projects[i]
		scope := projectID{Tenant: rows.tenant, Project: project.Project.ID}
		for _, repo := range project.Repositories {
			if ref, found := refs[repositoryID{Scope: scope, Repo: repo.ID}]; found {
				project.RepositoryRefs = append(project.RepositoryRefs, ref)
			}
		}
	}
	for _, key := range slices.SortedFunc(maps.Keys(rows.repositoryReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry, err := decodeArchiveRepositoryReceipt(key, rows.repositoryReceipts[key], refs, func(binding storage.RuntimeRepository) (storage.RuntimeRepository, error) {
			return rows.repositories[repositoryID{Scope: key.Scope, Repo: binding.ID}].runtimeRepository(), nil
		})
		if err != nil {
			return err
		}
		image.RepositoryReceipts = append(image.RepositoryReceipts, entry)
	}
	return nil
}

// validArchiveBranchInventory enforces the same complete and canonical order used at publication.
func validArchiveBranchInventory(in storage.RuntimeBranchInventory) bool {
	if in.Version < 1 || in.ObservedAt == nil || in.ObservedAt.IsZero() {
		return false
	}
	ordered, _, err := storage.NormalizeBranchObservation(in.Version, in.DefaultBranch, in.Branches)
	return err == nil && slices.Equal(ordered, in.Branches)
}

// projectRefPolicy preserves the stored grant set and rejects missing project membership and duplicate Agents.
func (rows *mongoArchiveRows) projectRefPolicy(row repositoryRefPolicy) (storage.RuntimeRefPolicy, error) {
	policy := storage.RuntimeRefPolicy{Version: row.Version, Mode: row.Mode, Grants: make(map[string][]string, len(row.Grants))}
	for _, grant := range row.Grants {
		id := grantID{Tenant: rows.tenant, Project: row.ID.Scope.Project, Actor: grant.Agent}
		_, member := rows.grants[id]
		if grant.Agent == archiveOwner {
			member = rows.agents[agentID{Tenant: rows.tenant, Actor: grant.Agent}].Owner
		}
		_, duplicate := policy.Grants[grant.Agent]
		if !member || duplicate || !slices.IsSorted(grant.Branches) {
			return policy, errors.New("MongoDB archive repository ref grant has invalid project membership or order")
		}
		policy.Grants[grant.Agent] = grant.Branches
	}
	if _, known := rows.repositories[row.ID]; !known || row.Version < 1 || storage.ValidateRuntimeRefPolicy(policy) != nil {
		return policy, errors.New("MongoDB archive repository ref policy has an invalid repository or version")
	}
	return policy, nil
}

// decodeArchiveRepositoryReceipt checks original request coordinates and preserves the exact response.
func decodeArchiveRepositoryReceipt(id receiptID, row taskResultReceipt, refs map[repositoryID]storage.RuntimeArchiveRepositoryRefs,
	lookup func(storage.RuntimeRepository) (storage.RuntimeRepository, error)) (storage.RuntimeArchiveReceipt, error) {
	var out storage.RuntimeArchiveReceipt
	key := storage.CommandKey{Project: id.Scope.Project, Principal: "@owner", Kind: id.Kind, RequestID: id.Request}
	if id != projectCommandReceiptID(id.Scope, key) || !identifier.MatchString(id.Request) ||
		!archiveDigest(row.Fingerprint) || row.Count != 1 || row.CredentialFingerprint != "" {
		return out, errors.New("MongoDB archive repository receipt has invalid request coordinates")
	}
	out = storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: storage.Receipt{Fingerprint: row.Fingerprint, Body: row.Body}}
	var fingerprint string
	var err error
	switch id.Kind {
	case storage.BranchInventoryKind:
		fingerprint, err = archivedInventoryFingerprint(id, row.Body, refs)
	case storage.RefPolicyKind:
		fingerprint, err = archivedRefPolicyFingerprint(id, row.Body, refs)
	case storage.RepositoryLinkKind:
		binding, err := storage.DecodeRepositoryLinkReceipt(key, out.Receipt)
		if err != nil {
			return storage.RuntimeArchiveReceipt{}, err
		}
		stored, err := lookup(binding)
		if err != nil || stored != binding {
			return storage.RuntimeArchiveReceipt{}, errors.New("MongoDB archive repository receipt disagrees with the stored binding")
		}
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if fingerprint != row.Fingerprint {
		return out, errors.New("MongoDB archive repository receipt does not match the original request")
	}
	return out, nil
}

// archivedInventoryFingerprint relates a historical observation to the repository's current version.
func archivedInventoryFingerprint(id receiptID, body []byte, refs map[repositoryID]storage.RuntimeArchiveRepositoryRefs) (string, error) {
	var receipt storage.BranchInventoryReceipt
	if json.Unmarshal(body, &receipt) != nil || !validArchiveBranchInventory(receipt.Inventory) {
		return "", errors.New("MongoDB archive branch inventory receipt has an invalid result")
	}
	current := refs[repositoryID{Scope: id.Scope, Repo: receipt.Repository}].Inventory
	result := receipt.Inventory
	if current == nil {
		return "", errors.New("MongoDB archive branch inventory receipt has no stored observation")
	}
	observed := receiptTimeAtStoredPrecision(*current.ObservedAt, *result.ObservedAt)
	if result.Version > current.Version || observed.After(*current.ObservedAt) ||
		(result.Version == current.Version && (result.DefaultBranch != current.DefaultBranch ||
			!slices.Equal(result.Branches, current.Branches) || !observed.Equal(*current.ObservedAt))) {
		return "", errors.New("MongoDB archive branch inventory receipt disagrees with the stored observation")
	}
	cmd, err := (storage.BranchInventoryCommand{ExpectedVersion: result.Version - 1, DefaultBranch: result.DefaultBranch,
		Branches: result.Branches, RequestID: id.Request}).Prepare(receipt.Repository)
	return cmd.Fingerprint, err
}

// archivedRefPolicyFingerprint verifies a historical grant result and the expected predecessor version.
func archivedRefPolicyFingerprint(id receiptID, body []byte, refs map[repositoryID]storage.RuntimeArchiveRepositoryRefs) (string, error) {
	var receipt storage.RefPolicyReceipt
	if json.Unmarshal(body, &receipt) != nil {
		return "", errors.New("MongoDB archive ref policy receipt has an invalid result")
	}
	policy, err := storage.MatchRefPolicyReceipt(receipt, receipt.Repository)
	current := refs[repositoryID{Scope: id.Scope, Repo: receipt.Repository}].Policy
	if err != nil || current == nil || policy.Version > current.Version ||
		(policy.Version == current.Version && (policy.Mode != current.Mode || !maps.EqualFunc(policy.Grants, current.Grants, slices.Equal))) {
		return "", errors.New("MongoDB archive ref policy receipt disagrees with the stored policy")
	}
	policy.Version--
	return (storage.RefPolicyCommand{Policy: policy, RequestID: id.Request}).Fingerprint(receipt.Repository)
}
