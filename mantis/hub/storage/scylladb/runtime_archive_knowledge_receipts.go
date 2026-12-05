// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (k *archivedKnowledge) addKnowledgeReceipt(coordinate string, body []byte) error {
	parts := strings.Split(coordinate, "/")
	if len(parts) != 4 || k.projects[parts[1]] == nil || !storage.ValidRuntimeIdentifier(parts[3]) {
		return ErrNodeIntegrity
	}
	command := storage.CommandKey{Kind: parts[0], Project: parts[1], Principal: parts[2], RequestID: parts[3]}
	principal := command.Principal
	if principal == "@owner" {
		principal = runtimeOwner
	}
	receipt, err := decodeArchiveValue[storage.Receipt](body)
	if err != nil || !validNodeRef(receipt.Fingerprint) || receipt.CredentialFingerprint != "" || !k.validActor(principal) {
		return ErrNodeIntegrity
	}
	switch command.Kind {
	case storage.DocumentWriteKind:
		meta, err := decodeArchiveValue[storage.DocumentMeta](receipt.Body)
		if err != nil || meta.Project != command.Project || meta.Author != principal || k.documents[meta.DocumentRef].Meta != meta {
			return ErrNodeIntegrity
		}
	case storage.MemoryWriteKind:
		// Replay checks the input fingerprint before reading the authorized revision.
		meta, err := storage.DecodeMemoryWriteReceipt(receipt.Body)
		if err != nil || !k.validActor(meta.Author) || (meta.FileKey != "" && command.Principal != "@owner") {
			return ErrNodeIntegrity
		}
	case "memory-delete":
		deletion, err := decodeArchiveValue[storage.MemoryDeletion](receipt.Body)
		if err != nil || deletion.Project != command.Project || deletion.Version != 0 || !k.validMemory(deletion.MemoryRef) ||
			deletion.ThroughVersion <= 0 || deletion.DeletedAt.IsZero() || command.Principal != principal {
			return ErrNodeIntegrity
		}
		ref := deletion.MemoryRef
		ref.Version = deletion.ThroughVersion
		if _, duplicate := k.deletions[ref]; duplicate {
			return ErrNodeIntegrity
		}
		k.deletions[ref] = archivedMemoryDeletion{MemoryDeletion: deletion, Actor: principal}
	case "memory-file-sync", "memory-file-resolve":
		if principal != runtimeOwner || command.Principal != runtimeOwner {
			return ErrNodeIntegrity
		}
		if err := k.checkFileSyncReceipt(command, receipt.Body); err != nil {
			return err
		}
	case storage.MemoryFilePinKind:
		if err := storage.ValidateMemoryFilePinReceipt(command, receipt); err != nil {
			return ErrNodeIntegrity
		}
	case storage.MemoryFileRetentionKind:
		if err := storage.ValidateMemoryFileRetentionReceipt(command, receipt); err != nil {
			return ErrNodeIntegrity
		}
	case storage.MemorySearchRebuildKind:
		if err := storage.ValidateMemorySearchRebuildReceipt(command, receipt); err != nil {
			return ErrNodeIntegrity
		}
	case storage.KnowledgeRetentionKind:
		if command.Principal != "@owner" {
			return ErrNodeIntegrity
		}
		if _, err := decodeKnowledgeRetentionReceipt(receipt, receipt.Fingerprint, 1000); err != nil {
			return err
		}
	default:
		return ErrNodeIntegrity
	}
	k.receipts = append(k.receipts, storage.RuntimeArchiveEncryptedReceipt{CommandKey: command, Receipt: receipt})
	return nil
}

func (k archivedKnowledge) checkFileSyncReceipt(command storage.CommandKey, body []byte) error {
	out, err := decodeArchiveValue[storage.MemoryFileSyncResult](body)
	if err != nil || out.Head.Version < 1 || (out.Head.Deleted && out.Head.Digest != "") ||
		(!out.Head.Deleted && !validNodeRef(out.Head.Digest)) {
		return ErrNodeIntegrity
	}
	if out.State == "applied" || out.State == "unchanged" {
		if command.Kind == "memory-file-sync" && out.ConflictID == "" && !out.Head.Deleted {
			return nil
		}
		return ErrNodeIntegrity
	}
	scope := storage.ProjectKey{Tenant: k.tenant, Project: command.Project}
	conflict, exists := k.conflicts[scope][out.ConflictID]
	if !exists {
		return ErrNodeIntegrity
	}
	switch out.State {
	case "conflict":
		if command.Kind == "memory-file-sync" && conflict.Observed == out.Head.Version {
			return nil
		}
	case "resolved":
		if command.Kind == "memory-file-resolve" && conflict.Resolution != "" && conflict.Resolved == out.Head.Version {
			return nil
		}
	}
	return ErrNodeIntegrity
}
