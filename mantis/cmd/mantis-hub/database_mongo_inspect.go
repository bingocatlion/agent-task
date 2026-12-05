// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
)

type mongoArchiveInspection struct {
	WriteFreeze                *mongodb.TenantWriteFreeze `json:"write_freeze,omitempty"`
	Seal                       *storage.MongoCutoverSeal  `json:"seal,omitempty"`
	Tenant                     string                     `json:"tenant"`
	Phase                      string                     `json:"phase"`
	SchemaVersion              int                        `json:"schema_version"`
	ManifestSHA256             string                     `json:"manifest_sha256"`
	TenantSHA256               string                     `json:"tenant_sha256"`
	BackupCreated              time.Time                  `json:"backup_created"`
	Projects                   int                        `json:"projects"`
	Repositories               int                        `json:"repositories"`
	Plans                      int                        `json:"plans"`
	PlanPreviews               int                        `json:"plan_previews"`
	PlanStages                 int                        `json:"plan_stages"`
	PlanParts                  int                        `json:"plan_bundle_parts"`
	PlanConflicts              int                        `json:"plan_import_conflicts"`
	Tasks                      int                        `json:"tasks"`
	Dependencies               int                        `json:"dependencies"`
	Events                     int                        `json:"events"`
	Agents                     int                        `json:"agents"`
	Grants                     int                        `json:"project_grants"`
	Credentials                int                        `json:"credentials"`
	Revoked                    int                        `json:"revoked_credentials"`
	Leases                     int                        `json:"leases"`
	Submissions                int                        `json:"submissions"`
	ReworkPreferences          int                        `json:"rework_preferences"`
	PendingWritebacks          int                        `json:"pending_writebacks"`
	WritebackReceipts          int                        `json:"writeback_receipts"`
	CheckpointVersions         int                        `json:"checkpoint_versions"`
	TaskReceipts               int                        `json:"task_receipts"`
	ClaimReceipts              int                        `json:"claim_receipts"`
	CredentialReceipts         int                        `json:"credential_receipts"`
	Enrollments                int                        `json:"agent_enrollments"`
	Registrations              int                        `json:"agent_registrations"`
	RegistrationReceipts       int                        `json:"registration_receipts"`
	RunnerBindings             int                        `json:"runner_bindings"`
	RunnerPolicies             int                        `json:"runner_auto_policies"`
	RunnerDispatches           int                        `json:"runner_dispatches"`
	DocumentVersions           int                        `json:"document_versions"`
	MemoryVersions             int                        `json:"memory_versions"`
	KnowledgeRetentionReceipts int                        `json:"knowledge_retention_receipts"`
	LegacyRuleVersions         int                        `json:"legacy_rule_versions"`
	LegacyRuleBindings         int                        `json:"legacy_rule_bindings"`
	RuleSets                   int                        `json:"rule_sets"`
	RuleFileVersions           int                        `json:"rule_file_versions"`
	RuleSetReleases            int                        `json:"rule_set_releases"`
	RuleSetBindings            int                        `json:"project_rule_sets"`
	RuleOverrides              int                        `json:"project_rule_overrides"`
	RuleGrants                 int                        `json:"rule_grants"`
	RuleSyncStates             int                        `json:"rule_sync_states"`
	RuleSyncReceipts           int                        `json:"rule_sync_receipts"`
	BranchInventories          int                        `json:"repository_branch_inventories"`
	RefPolicies                int                        `json:"repository_ref_policies"`
	RefGrants                  int                        `json:"repository_ref_grants"`
	RepositoryReceipts         int                        `json:"repository_receipts"`
	GraphBuilds                int                        `json:"graph_builds"`
	GraphTargets               int                        `json:"graph_targets"`
	GraphSnapshots             int                        `json:"graph_snapshots"`
	GraphKeys                  int                        `json:"graph_content_keys"`
	GraphReceipts              int                        `json:"graph_publication_receipts"`
	AgentPresence              int                        `json:"agent_presence"`
	Unmapped                   map[string]int             `json:"unmapped"`
}

func inspectMongoArchive(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("db-mongo-inspect", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant to project from the encrypted MongoDB backup")
	directory := flags.String("backup", "", "Directory containing the encrypted backup bundle")
	keyFile := flags.String("backup-key-file", "", "Path to the independent backup keyring")
	verify := flags.Bool("verify-live-source", false, "Compare the archive with its currently frozen MongoDB source")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !storage.ValidRuntimeIdentifier(*tenant) || *directory == "" {
		return errors.New("db-mongo-inspect requires -backup and a valid -tenant")
	}
	image, manifest, err := loadMongoRuntimeArchive(ctx, *tenant, *directory, *keyFile)
	if err != nil {
		return err
	}
	phase := "preflight"
	if *verify {
		if err := verifyMongoArchiveSource(ctx, flags, image); err != nil {
			return err
		}
		phase = "source_verified"
	}
	digest, err := mongoManifestDigest(manifest)
	if err != nil {
		return err
	}
	report := mongoArchiveInspection{WriteFreeze: image.WriteFreeze, Seal: image.Seal, Tenant: image.Tenant, Phase: phase, SchemaVersion: image.CatalogVersion,
		ManifestSHA256: digest, TenantSHA256: image.TenantSHA256, BackupCreated: manifest.CreatedAt,
		Projects: len(image.Projects), Agents: len(image.Authority.Agents), Grants: len(image.Authority.Grants),
		Credentials: len(image.Authority.Credentials), Leases: len(image.Leases), Submissions: len(image.Submissions),
		ReworkPreferences: len(image.Preferences), PendingWritebacks: len(image.PendingWritebacks),
		WritebackReceipts:  len(image.WritebackReceipts),
		CheckpointVersions: len(image.CheckpointHistory),
		TaskReceipts:       len(image.CommandReceipts), ClaimReceipts: len(image.ClaimReceipts),
		CredentialReceipts: len(image.CredentialReceipts), DocumentVersions: image.DocumentVersionCount(),
		Enrollments: len(image.Registrations.Invitations), Registrations: len(image.Registrations.Applications),
		RegistrationReceipts: len(image.Registrations.Receipts),
		RunnerBindings:       len(image.Runner.Bindings), RunnerPolicies: len(image.Runner.Policies), RunnerDispatches: len(image.Runner.Dispatches),
		MemoryVersions: image.MemoryVersionCount(), KnowledgeRetentionReceipts: image.KnowledgeRetentionReceiptCount(),
		LegacyRuleVersions: len(image.LegacyRules), RuleSets: len(image.RuleSets), RuleGrants: len(image.RuleGrants),
		RuleSyncStates: len(image.RuleSyncStates), RuleSyncReceipts: len(image.RuleSyncReceipts),
		RepositoryReceipts: len(image.RepositoryReceipts), AgentPresence: len(image.Presence), Unmapped: image.Unmapped}
	report.PlanPreviews, report.PlanStages, report.PlanParts = image.PlanDraftCounts()
	report.PlanConflicts = image.PlanConflictCount()
	report.GraphBuilds, report.GraphTargets, report.GraphSnapshots, report.GraphKeys = image.GraphCounts()
	for _, receipt := range image.RepositoryReceipts {
		if receipt.Kind == storage.GraphPublicationKind {
			report.GraphReceipts++
			report.RepositoryReceipts--
		}
	}
	for _, set := range image.RuleSets {
		report.RuleFileVersions += len(set.Files)
		report.RuleSetReleases += len(set.Releases)
	}
	for _, project := range image.Projects {
		for _, ref := range project.RepositoryRefs {
			if ref.Inventory != nil {
				report.BranchInventories++
			}
			if ref.Policy != nil {
				report.RefPolicies++
				for _, branches := range ref.Policy.Grants {
					report.RefGrants += len(branches)
				}
			}
		}
		report.LegacyRuleBindings += len(project.LegacyBindings)
		report.RuleSetBindings += len(project.RuleBindings)
		report.RuleOverrides += len(project.RuleOverrides)
		report.Repositories += len(project.Repositories)
		report.Plans += len(project.Plans)
		report.Tasks += len(project.Tasks)
		report.Events += len(project.Events)
		for _, task := range project.Tasks {
			report.Dependencies += len(task.DependencyEdges)
		}
	}
	for _, credential := range image.Authority.Credentials {
		if credential.Revoked {
			report.Revoked++
		}
	}
	return json.NewEncoder(output).Encode(report)
}

func loadMongoRuntimeArchive(ctx context.Context, tenant, directory, keyFile string) (mongodb.RuntimeArchive, storage.SnapshotManifest, error) {
	keys, err := mongoBackupKeys(keyFile)
	if err != nil {
		return mongodb.RuntimeArchive{}, storage.SnapshotManifest{}, err
	}
	var image mongodb.RuntimeArchive
	manifest, err := hub.VerifyMongoBackup(ctx, keys, directory, func(ctx context.Context, src io.ReaderAt, size int64) (
		storage.MigrationStatus, []storage.SnapshotFile, error,
	) {
		projected, status, files, err := mongodb.ProjectCatalogRuntime(ctx, src, size, tenant)
		image = projected
		return status, files, err
	})
	if err == nil {
		image.OpenGraphObject = func(ctx context.Context, member storage.SnapshotFile) (io.ReadCloser, error) {
			return hub.OpenMongoBackupGraph(ctx, directory, member)
		}
	}
	return image, manifest, err
}

func mongoManifestDigest(manifest storage.SnapshotManifest) (string, error) {
	binding, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(binding)
	return hex.EncodeToString(digest[:]), nil
}

func verifyMongoArchiveSource(ctx context.Context, flags *flag.FlagSet, image mongodb.RuntimeArchive) (resultErr error) {
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if len(owner) < 16 {
		return errors.New("MongoDB live source verification requires MANTIS_OWNER_TOKEN")
	}
	store, err := openMongoSchema(ctx, flags, mongodb.Options{})
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, (mongoDatabaseCloser{store}).Close()) }()
	if err := auditMongoStartup(ctx, store, "audit"); err != nil {
		return err
	}
	return store.VerifyFrozenCatalog(ctx, owner, image)
}
