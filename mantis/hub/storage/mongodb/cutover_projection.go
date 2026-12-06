// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

// VerifyCutoverContentKeys authenticates the source keys even when a stage
// retry will reuse document and memory rows that were already copied.
func (archive RuntimeArchive) VerifyCutoverContentKeys(ctx context.Context, keys *storage.ContentKeyring) error {
	for _, registrations := range []map[contentKeyID]contentKeyDocument{archive.documentKeys, archive.memoryKeys, archive.planDrafts.keys, archive.planConflictKeys} {
		if len(registrations) != 0 {
			if err := verifyArchiveKnowledgeKeys(ctx, keys, registrations); err != nil {
				return err
			}
		}
	}
	if len(archive.graphKeys) != 0 {
		return verifyArchiveContentKeys(ctx, keys, archive.graphKeys, graphContentNamespace)
	}
	return nil
}

// CutoverProjection converts current MongoDB state to the shared row contract.
// Storage-specific state remains explicit until it can be imported losslessly.
func (archive RuntimeArchive) CutoverProjection(observed time.Time, keys *storage.ContentKeyring) storage.RuntimeArchive {
	image := storage.RuntimeArchive{Tenant: archive.Tenant, CatalogVersion: archive.CatalogVersion,
		Authority: archive.Authority, Registrations: archive.Registrations, Runner: archive.Runner,
		CommittedAt: observed, Unmapped: make(map[string]int, len(archive.Unmapped)),
		Execution: storage.RuntimeArchiveExecution{Leases: archive.Leases, ClaimReceipts: archive.ClaimReceipts,
			PendingWritebacks: archive.PendingWritebacks, Writebacks: archive.WritebackReceipts},
		Preferences: archive.Preferences, LegacyRules: archive.LegacyRules, LegacyRuleReceipts: archive.LegacyRuleReceipts,
		RuleSets: archive.RuleSets, RuleGrants: archive.RuleGrants, RuleSyncStates: archive.RuleSyncStates,
		RuleSyncReceipts:   archive.RuleSyncReceipts,
		RepositoryReceipts: archive.RepositoryReceipts,
		Presence:           archive.Presence,
		History: storage.RuntimeArchiveHistory{Submissions: archive.Submissions, Checkpoints: archive.CheckpointHistory,
			CommandReceipts: archive.CommandReceipts}}
	maps.Copy(image.Unmapped, archive.Unmapped)
	image.PlanDrafts = archive.planDrafts.cutoverTables(archive.Tenant, keys)
	image.PlanConflicts = archive.planConflictTable(keys)
	if len(archive.graphSnapshots) != 0 {
		image.GraphSnapshotCount = len(archive.graphSnapshots)
		image.GraphSourceKeyCount = len(archive.graphKeys)
		image.OpenGraphs = func(ctx context.Context) (storage.CutoverGraphs, error) {
			if archive.OpenGraphObject == nil {
				return nil, errors.New("MongoDB graph cutover requires the original backup objects")
			}
			if err := verifyArchiveContentKeys(ctx, keys, archive.graphKeys, graphContentNamespace); err != nil {
				return nil, err
			}
			return &mongoArchiveGraphStream{snapshots: archive.graphSnapshots, keys: keys, open: archive.OpenGraphObject}, nil
		}
	}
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
		image.MemoryTables = append(image.MemoryTables, archive.memoryFileTables(keys)...)
	}
	if len(archive.memoryFileReceipts) != 0 {
		image.KnowledgeReceipts = append(slices.Clone(image.KnowledgeReceipts), archive.memoryFileReceipts...)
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
	image.PresenceReceipts = archive.PresenceReceipts
	image.ChecklistReceipts = archive.ChecklistReceipts
	image.ProvisionReceipts = archive.ProvisionReceipts
	image.RuleEditReceipts = archive.RuleEditReceipts
	image.RunnerReceipts = archive.RunnerReceipts
	image.PlanControlReceipts = archive.PlanControlReceipts
	image.RecoveryReceipts = archive.RecoveryReceipts
	for _, project := range archive.Projects {
		row := storage.RuntimeArchiveProject{Project: project.Project, Cursor: project.Cursor, LeaseClock: project.LeaseClock, DependencyVersion: project.DependencyVersion,
			Repositories: project.Repositories, RepositoryRefs: project.RepositoryRefs, RuleVariables: project.RuleVariables, Events: project.Events,
			GraphBuilds: project.GraphBuilds, GraphTargets: project.GraphTargets,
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
