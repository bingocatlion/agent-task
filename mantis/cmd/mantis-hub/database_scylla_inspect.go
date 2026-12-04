// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type scyllaArchiveInspection struct {
	Tenant              string                                       `json:"tenant"`
	Root                string                                       `json:"root"`
	Revision            int64                                        `json:"revision"`
	StorageEpoch        int64                                        `json:"storage_epoch"`
	CQLVersion          int                                          `json:"cql_version"`
	Projects            int                                          `json:"projects"`
	Repositories        int                                          `json:"repositories"`
	Plans               int                                          `json:"plans"`
	Tasks               int                                          `json:"tasks"`
	Events              int                                          `json:"events"`
	Agents              int                                          `json:"agents"`
	ProjectGrants       int                                          `json:"project_grants"`
	Credentials         int                                          `json:"credentials"`
	RevokedCredentials  int                                          `json:"revoked_credentials"`
	Leases              int                                          `json:"leases"`
	ClaimReceipts       int                                          `json:"claim_receipts"`
	RecoveryTickets     int                                          `json:"recovery_tickets"`
	PendingWritebacks   int                                          `json:"pending_writebacks"`
	WritebackReceipts   int                                          `json:"writeback_receipts"`
	CommandReceipts     int                                          `json:"command_receipts"`
	CheckpointVersions  int                                          `json:"checkpoint_versions"`
	Submissions         int                                          `json:"submissions"`
	ChecklistEntries    int                                          `json:"checklist_entries"`
	RunnerBindings      int                                          `json:"runner_bindings"`
	RunnerPolicies      int                                          `json:"runner_policies"`
	SettledDispatches   int                                          `json:"settled_runner_dispatches"`
	PresenceRecords     int                                          `json:"presence_records"`
	ReworkPreferences   int                                          `json:"rework_preferences"`
	EligiblePreferences int                                          `json:"eligible_preferences"`
	Indexes             map[string]storage.RuntimeArchiveIndexCounts `json:"indexes"`
	Knowledge           storage.RuntimeArchiveKnowledgeCounts        `json:"knowledge"`
	Unmapped            map[string]int                               `json:"unmapped"`
}

func inspectScyllaArchive(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("db-scylla-inspect", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Expected tenant for the encrypted ScyllaDB backup")
	directory := flags.String("backup", "", "Directory containing the encrypted backup bundle")
	keyFile := flags.String("backup-key-file", "", "Path to the backup keyring")
	sourceKeyFile := flags.String("source-content-key-file", "", "Original ScyllaDB keyring for archived knowledge and graphs")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *directory == "" || !storage.ValidRuntimeIdentifier(*tenant) {
		return errors.New("db-scylla-inspect requires -backup and a valid -tenant")
	}
	projection, err := loadScyllaRuntimeArchive(ctx, *tenant, *directory, *keyFile, *sourceKeyFile)
	if err != nil {
		return err
	}
	report := scyllaArchiveInspection{Tenant: projection.Tenant, Root: projection.Root, Revision: projection.Revision,
		StorageEpoch: projection.StorageEpoch, CQLVersion: projection.CatalogVersion, Projects: len(projection.Projects), Unmapped: projection.Unmapped}
	report.PresenceRecords = len(projection.Presence)
	report.ReworkPreferences = len(projection.Preferences)
	report.Indexes = projection.Indexes
	report.Knowledge = projection.Knowledge
	for _, preference := range projection.Preferences {
		if preference.EligibleAtSnapshot {
			report.EligiblePreferences++
		}
	}
	report.Leases = len(projection.Execution.Leases)
	report.ClaimReceipts = len(projection.Execution.ClaimReceipts)
	report.RecoveryTickets = len(projection.Execution.RecoveryTickets)
	report.PendingWritebacks = len(projection.Execution.PendingWritebacks)
	report.WritebackReceipts = len(projection.Execution.Writebacks)
	report.CommandReceipts = len(projection.History.CommandReceipts)
	report.CheckpointVersions = len(projection.History.Checkpoints)
	report.Submissions = len(projection.History.Submissions)
	report.ChecklistEntries = len(projection.History.Checklist)
	report.RunnerBindings = len(projection.Runner.Bindings)
	report.RunnerPolicies = len(projection.Runner.Policies)
	report.SettledDispatches = len(projection.Runner.Dispatches)
	report.Agents = len(projection.Authority.Agents)
	report.ProjectGrants = len(projection.Authority.Grants)
	report.Credentials = len(projection.Authority.Credentials)
	for _, credential := range projection.Authority.Credentials {
		if credential.Revoked {
			report.RevokedCredentials++
		}
	}
	for _, project := range projection.Projects {
		report.Repositories += len(project.Repositories)
		report.Plans += len(project.Plans)
		report.Tasks += len(project.Tasks)
		report.Events += len(project.Events)
	}
	return json.NewEncoder(output).Encode(report)
}

// loadScyllaRuntimeArchive authenticates the backup and verifies its reachable business records.
func loadScyllaRuntimeArchive(ctx context.Context, tenant, directory, keyFile, sourceKeyFile string) (storage.RuntimeArchive, error) {
	keys, err := scyllaBackupKeys(keyFile)
	if err != nil {
		return storage.RuntimeArchive{}, err
	}
	_, archive, err := hub.LoadScyllaBackup(ctx, keys, tenant, directory)
	if err != nil {
		return storage.RuntimeArchive{}, err
	}
	if sourceKeyFile == "" {
		return scylladb.ProjectRuntimeArchive(ctx, archive)
	}
	sourceKeys, err := storage.LoadContentKeys(sourceKeyFile)
	if err != nil {
		return storage.RuntimeArchive{}, err
	}
	return scylladb.ProjectRuntimeArchiveWithContentKeys(ctx, archive, sourceKeys)
}
