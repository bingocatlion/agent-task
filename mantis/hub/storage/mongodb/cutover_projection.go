// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

// VerifyCutoverContentKeys authenticates the source keys even when a stage
// retry will reuse document and memory rows that were already copied.
func (archive RuntimeArchive) VerifyCutoverContentKeys(ctx context.Context, keys *storage.ContentKeyring) error {
	for _, registrations := range []map[contentKeyID]contentKeyDocument{archive.documentKeys, archive.memoryKeys} {
		if len(registrations) != 0 {
			if err := verifyArchiveKnowledgeKeys(ctx, keys, registrations); err != nil {
				return err
			}
		}
	}
	return nil
}

// CutoverProjection converts current MongoDB state to the shared row contract.
// Storage-specific state remains explicit until it can be imported losslessly.
func (archive RuntimeArchive) CutoverProjection(observed time.Time, keys *storage.ContentKeyring) storage.RuntimeArchive {
	image := storage.RuntimeArchive{Tenant: archive.Tenant, CatalogVersion: archive.CatalogVersion,
		Authority: archive.Authority, CommittedAt: observed, Unmapped: make(map[string]int, len(archive.Unmapped)),
		Execution: storage.RuntimeArchiveExecution{Leases: archive.Leases, ClaimReceipts: archive.ClaimReceipts,
			PendingWritebacks: archive.PendingWritebacks, Writebacks: archive.WritebackReceipts},
		Preferences: archive.Preferences, LegacyRules: archive.LegacyRules,
		RuleSets: archive.RuleSets, RuleGrants: archive.RuleGrants, RuleSyncStates: archive.RuleSyncStates,
		RuleSyncReceipts:   archive.RuleSyncReceipts,
		RepositoryReceipts: archive.RepositoryReceipts,
		Presence:           archive.Presence,
		History: storage.RuntimeArchiveHistory{Submissions: archive.Submissions, Checkpoints: archive.CheckpointHistory,
			CommandReceipts: archive.CommandReceipts}}
	maps.Copy(image.Unmapped, archive.Unmapped)
	if len(archive.documents) != 0 {
		image.OpenDocuments = func(ctx context.Context) (storage.CutoverDocuments, error) {
			return archive.openDocuments(ctx, keys)
		}
		image.Knowledge.Documents = len(archive.documents)
		image.Knowledge.DocumentSourceKeys = len(archive.documentKeys)
		image.KnowledgeReceipts = archive.documentReceipts
	}
	if len(archive.memoryRevisions) != 0 {
		image.MemoryTables = archive.memoryTables(keys)
		image.Knowledge.MemoryVersions = len(archive.memoryRevisions)
		image.Knowledge.MemoryHeads = archive.memoryHeadCount
		image.Knowledge.Tombstones = len(archive.memoryTombstones)
		image.Knowledge.MemorySourceKeys = len(archive.memoryKeys)
		image.KnowledgeReceipts = append(slices.Clone(image.KnowledgeReceipts), archive.memoryReceipts...)
		image.Knowledge.FileConflicts = len(archive.memoryFileConflicts)
		image.Knowledge.FilePins = len(archive.memoryFilePins)
		image.KnowledgeReceipts = append(image.KnowledgeReceipts, archive.memoryFileReceipts...)
		image.MemoryTables = append(image.MemoryTables, archive.memoryFileTables(keys)...)
	}
	if len(archive.retentionReceipts) != 0 {
		image.KnowledgeReceipts = append(slices.Clone(image.KnowledgeReceipts), archive.retentionReceipts...)
	}
	for _, receipt := range archive.CredentialReceipts {
		if receipt.Kind == storage.CredentialIssuanceKind {
			image.CredentialIssuances = append(image.CredentialIssuances, receipt)
		} else {
			image.CredentialLifecycle = append(image.CredentialLifecycle, receipt)
		}
	}
	for _, project := range archive.Projects {
		row := storage.RuntimeArchiveProject{Project: project.Project, Cursor: project.Cursor, LeaseClock: project.LeaseClock, DependencyVersion: project.DependencyVersion,
			Repositories: project.Repositories, RepositoryRefs: project.RepositoryRefs, RuleVariables: project.RuleVariables, Events: project.Events,
			LegacyBindings: project.LegacyBindings, RuleBindings: project.RuleBindings, RuleOverrides: project.RuleOverrides}
		for _, plan := range project.Plans {
			plan.RuntimeArchivePlan.ImportVersion = int64(plan.ImportVersion)
			row.Plans = append(row.Plans, plan.RuntimeArchivePlan)
		}
		for _, task := range project.Tasks {
			row.Tasks = append(row.Tasks, storage.RuntimeArchiveTask{RuntimeTask: task.RuntimeTask, CreatedCursor: task.Position,
				Ordinal: task.Ordinal, DependencyEdges: task.DependencyEdges})
			if task.Fingerprint != "" {
				image.History.Checklist = append(image.History.Checklist, storage.RuntimeArchiveChecklistEntry{
					Project: project.Project.ID, TaskID: task.ID, Fingerprint: task.Fingerprint})
			}
		}
		image.Projects = append(image.Projects, row)
	}
	return image
}
