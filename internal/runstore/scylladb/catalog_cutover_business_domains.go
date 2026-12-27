// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	scyllaCutoverBusinessDomainVersion = scyllaProjectCutoverCatalogVersion + 1
	scyllaCutoverBusinessScopeVersion  = scyllaCutoverBusinessDomainVersion + 3
	scyllaCutoverInsightVersion        = scyllaCutoverBusinessScopeVersion + 5
	scyllaCutoverNativeReportVersion   = scyllaCutoverInsightVersion + 4
	scyllaCutoverRunFamilyVersion      = scyllaCutoverNativeReportVersion + 4
)

type scyllaCutoverCatalogExtension struct {
	target  int
	records []catalogRecord
	tables  []MySQLScyllaCutoverTable
}

func (extension scyllaCutoverCatalogExtension) appliedVersion() int {
	version := scyllaProjectCutoverCatalogVersion + len(extension.records)
	if len(extension.records) > 0 && extension.records[len(extension.records)-1].state == catalogPrepared {
		version--
	}
	return version
}

func (extension scyllaCutoverCatalogExtension) same(other scyllaCutoverCatalogExtension) bool {
	return extension.target == other.target && slices.Equal(extension.records, other.records) && slices.Equal(extension.tables, other.tables)
}

// MySQLScyllaCutoverBusinessDomainReceipt is the original v30 attestation. Its
// encoding stays stable after the scope inventories have been installed.
type MySQLScyllaCutoverBusinessDomainReceipt struct {
	Kind                  string                     `json:"kind"`
	VerifiedCutoverSHA256 string                     `json:"verifiedCutoverSha256"`
	Release               executionstorage.Migration `json:"release"`
	StartedAt             string                     `json:"startedAt"`
	TableID               gocql.UUID                 `json:"tableId"`
}

type cutoverReportReleaseReceipt struct {
	Release   executionstorage.Migration `json:"release"`
	StartedAt string                     `json:"startedAt"`
}

// MySQLScyllaCutoverBusinessScopeReceipt authorizes opening the v33 project
// and Issue inventories, with their schema and v30 predecessor pinned.
type MySQLScyllaCutoverBusinessScopeReceipt struct {
	Kind                    string                        `json:"kind"`
	VerifiedCutoverSHA256   string                        `json:"verifiedCutoverSha256"`
	VerifiedDirectorySHA256 string                        `json:"verifiedDirectorySha256"`
	Releases                []cutoverReportReleaseReceipt `json:"releases"`
	Tables                  []MySQLScyllaCutoverTable     `json:"tables"`
}

// MySQLScyllaCutoverInsightReceipt binds the live Insight releases to the
// independently audited business scope and the expanded physical catalog.
type MySQLScyllaCutoverInsightReceipt struct {
	Kind                  string                        `json:"kind"`
	VerifiedCutoverSHA256 string                        `json:"verifiedCutoverSha256"`
	VerifiedScopeSHA256   string                        `json:"verifiedScopeSha256"`
	Releases              []cutoverReportReleaseReceipt `json:"releases"`
	Tables                []MySQLScyllaCutoverTable     `json:"tables"`
}

// MySQLScyllaCutoverNativeReportReceipt attests the native Run census and MR
// observation schema. It is independent of the imported report facts.
type MySQLScyllaCutoverNativeReportReceipt struct {
	Kind                  string                        `json:"kind"`
	VerifiedCutoverSHA256 string                        `json:"verifiedCutoverSha256"`
	VerifiedInsightSHA256 string                        `json:"verifiedInsightSha256"`
	Releases              []cutoverReportReleaseReceipt `json:"releases"`
	Tables                []MySQLScyllaCutoverTable     `json:"tables"`
}

type MySQLScyllaCutoverRunFamilyReceipt struct {
	Kind                       string                        `json:"kind"`
	VerifiedCutoverSHA256      string                        `json:"verifiedCutoverSha256"`
	VerifiedNativeReportSHA256 string                        `json:"verifiedNativeReportSha256"`
	Releases                   []cutoverReportReleaseReceipt `json:"releases"`
	Tables                     []MySQLScyllaCutoverTable     `json:"tables"`
}

func readCutoverBusinessDomainPlan() ([]catalogMigration, error) {
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return nil, err
	}
	return appendBusinessDomainCatalogRelease(plan)
}

func readCutoverBusinessScopePlan() ([]catalogMigration, error) {
	plan, err := readCutoverBusinessDomainPlan()
	if err != nil {
		return nil, err
	}
	for _, extend := range []func([]catalogMigration) ([]catalogMigration, error){
		extendBusinessDomainAssignmentCatalogPlan,
		extendBusinessReportProjectCatalogPlan,
		extendBusinessReportIssueCatalogPlan,
	} {
		plan, err = extend(plan)
		if err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func readCutoverInsightPlan() ([]catalogMigration, error) {
	plan, err := readCutoverBusinessScopePlan()
	if err != nil {
		return nil, err
	}
	for _, extend := range []func([]catalogMigration) ([]catalogMigration, error){
		extendInsightSourcesCatalogPlan,
		extendInsightExecutionWriteCatalogPlan,
		extendInsightSourceHistoryCatalogPlan,
		extendInsightProjectHistoryCatalogPlan,
		extendInsightManagementCatalogPlan,
	} {
		plan, err = extend(plan)
		if err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func (target *mySQLScyllaTarget) readCutoverBusinessReportState(ctx context.Context, plan []catalogMigration) (scyllaProjectCutoverCatalog, scyllaCutoverCatalogExtension, error) {
	var zero scyllaProjectCutoverCatalog
	var none scyllaCutoverCatalogExtension
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if err := db.checkKeyspace(ctx); err != nil {
		return zero, none, err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil {
		return zero, none, err
	}
	audit := state.audit
	if audit.Version < scyllaProjectCutoverCatalogVersion {
		return zero, none, errors.New("ScyllaDB report catalog requires the fully installed v29 authority")
	}
	base := audit
	base.Version = scyllaProjectCutoverCatalogVersion
	base.History = audit.History[:base.Version]
	base.Attempts = nil
	catalog, err := target.readCutoverCatalogState(ctx, db, plan, base, false)
	if err != nil {
		return zero, none, err
	}
	extension := scyllaCutoverCatalogExtension{target: len(plan)}
	if audit.Version == base.Version && len(audit.Attempts) == 0 {
		return catalog, extension, nil
	}
	tables, err := db.listTables(ctx)
	if err != nil {
		return zero, none, err
	}
	for _, step := range plan[base.Version : audit.Version+len(audit.Attempts)] {
		row, err := readCutoverBusinessReportRelease(ctx, db, step, audit)
		if err != nil {
			return zero, none, err
		}
		extension.records = append(extension.records, row)
		for _, table := range step.tables {
			if !tables[table.name] {
				if row.state == catalogApplied {
					return zero, none, errors.New("ScyllaDB report catalog is missing an applied table")
				}
				continue
			}
			id, err := target.handoffTableID(ctx, db.keyspace, table.name)
			if err != nil {
				return zero, none, err
			}
			extension.tables = append(extension.tables, MySQLScyllaCutoverTable{Name: table.name, ID: id})
		}
	}
	slices.SortFunc(extension.tables, func(a, b MySQLScyllaCutoverTable) int { return strings.Compare(a.Name, b.Name) })
	return catalog, extension, nil
}

func readCutoverBusinessReportRelease(ctx context.Context, db catalogDB, step catalogMigration, audit executionstorage.Audit) (catalogRecord, error) {
	var zero catalogRecord
	row, err := db.serialRecord(ctx, step.Version)
	if err != nil || row.version != step.Version || row.filename != step.Filename || row.digest != step.SHA256 ||
		!validMySQLHistorySHA256(row.batch) || row.startedAt.IsZero() {
		return zero, errors.New("ScyllaDB report catalog has an invalid serial release record")
	}
	if audit.Version >= step.Version {
		applied := audit.History[step.Version-1]
		if row.state != catalogApplied || row.batch != applied.BatchID || row.appliedAt.Before(row.startedAt) || catalogTime(row.appliedAt) != applied.Applied {
			return zero, errors.New("ScyllaDB report catalog serial application differs from its audit")
		}
	} else if len(audit.Attempts) != 1 || row.state != catalogPrepared || !row.appliedAt.IsZero() ||
		row.batch != audit.Attempts[0].BatchID || catalogTime(row.startedAt) != audit.Attempts[0].StartedAt {
		return zero, errors.New("ScyllaDB report catalog serial preparation differs from its audit")
	}
	return row, nil
}

func cutoverReportReceiptRelease(row catalogRecord) cutoverReportReleaseReceipt {
	return cutoverReportReleaseReceipt{Release: executionstorage.Migration{Version: row.version,
		Filename: row.filename, SHA256: row.digest, BatchID: row.batch, Applied: catalogTime(row.appliedAt)}, StartedAt: catalogTime(row.startedAt)}
}

func (extension scyllaCutoverCatalogExtension) directoryReceipt(verifiedCutoverSHA256 string) MySQLScyllaCutoverBusinessDomainReceipt {
	release := cutoverReportReceiptRelease(extension.records[0])
	for _, table := range extension.tables {
		if table.Name == businessDomainTable {
			return MySQLScyllaCutoverBusinessDomainReceipt{Kind: "scylladb-cutover-business-domain-catalog",
				VerifiedCutoverSHA256: verifiedCutoverSHA256, Release: release.Release, StartedAt: release.StartedAt, TableID: table.ID}
		}
	}
	return MySQLScyllaCutoverBusinessDomainReceipt{}
}

func (extension scyllaCutoverCatalogExtension) scopeReceipt(cutoverSHA256, directorySHA256 string) MySQLScyllaCutoverBusinessScopeReceipt {
	receipt := MySQLScyllaCutoverBusinessScopeReceipt{Kind: "scylladb-cutover-business-scope-catalog",
		VerifiedCutoverSHA256: cutoverSHA256, VerifiedDirectorySHA256: directorySHA256}
	for _, row := range extension.records {
		if row.version <= scyllaCutoverBusinessScopeVersion {
			receipt.Releases = append(receipt.Releases, cutoverReportReceiptRelease(row))
		}
	}
	for _, table := range extension.tables {
		switch table.Name {
		case businessDomainTable, businessDomainHistoryTable, businessDomainProjectCandidatesTable, businessReportProjectTable, businessReportIssueTable:
			receipt.Tables = append(receipt.Tables, table)
		}
	}
	return receipt
}

func (extension scyllaCutoverCatalogExtension) insightReceipt(cutoverSHA256, scopeSHA256 string) MySQLScyllaCutoverInsightReceipt {
	receipt := MySQLScyllaCutoverInsightReceipt{Kind: "scylladb-cutover-insight-catalog",
		VerifiedCutoverSHA256: cutoverSHA256, VerifiedScopeSHA256: scopeSHA256}
	for _, row := range extension.records {
		if row.version <= scyllaCutoverInsightVersion {
			receipt.Releases = append(receipt.Releases, cutoverReportReceiptRelease(row))
		}
	}
	for _, table := range extension.tables {
		switch table.Name {
		case nativeMRObservationTable, nativeMRCandidateTable, businessReportRunTable, nativeMRTrackerTable,
			workflowReferenceFenceTable, runFamilyTable, runFamilyChildrenTable:
		default:
			receipt.Tables = append(receipt.Tables, table)
		}
	}
	return receipt
}

func (extension scyllaCutoverCatalogExtension) nativeReportReceipt(cutoverSHA256, insightSHA256 string) MySQLScyllaCutoverNativeReportReceipt {
	receipt := MySQLScyllaCutoverNativeReportReceipt{Kind: "scylladb-cutover-native-report-catalog",
		VerifiedCutoverSHA256: cutoverSHA256, VerifiedInsightSHA256: insightSHA256}
	for _, table := range extension.tables {
		switch table.Name {
		case workflowReferenceFenceTable, runFamilyTable, runFamilyChildrenTable:
		default:
			receipt.Tables = append(receipt.Tables, table)
		}
	}
	for _, row := range extension.records {
		if row.version <= scyllaCutoverNativeReportVersion {
			receipt.Releases = append(receipt.Releases, cutoverReportReceiptRelease(row))
		}
	}
	return receipt
}

func (extension scyllaCutoverCatalogExtension) runFamilyReceipt(cutoverSHA256, nativeReportSHA256 string) MySQLScyllaCutoverRunFamilyReceipt {
	receipt := MySQLScyllaCutoverRunFamilyReceipt{Kind: "scylladb-cutover-run-family-catalog",
		VerifiedCutoverSHA256: cutoverSHA256, VerifiedNativeReportSHA256: nativeReportSHA256, Tables: extension.tables}
	for _, row := range extension.records {
		receipt.Releases = append(receipt.Releases, cutoverReportReceiptRelease(row))
	}
	return receipt
}

func cutoverBusinessDomainBatch(predecessorSHA256 string, release executionstorage.Migration) (string, error) {
	return hashMySQLScyllaReport(struct {
		Kind    string                     `json:"kind"`
		Prior   string                     `json:"verifiedCutoverSha256"`
		Release executionstorage.Migration `json:"release"`
	}{"scylladb-cutover-business-domain-install", predecessorSHA256, release})
}

type cutoverReportReceipts struct {
	cutover, directory, scope, insight, nativeReport string
}

func (receipts cutoverReportReceipts) predecessor(version int) string {
	switch {
	case version == scyllaCutoverBusinessDomainVersion:
		return receipts.cutover
	case version <= scyllaCutoverBusinessScopeVersion:
		return receipts.directory
	case version <= scyllaCutoverInsightVersion:
		return receipts.scope
	case version <= scyllaCutoverNativeReportVersion:
		return receipts.insight
	default:
		return receipts.nativeReport
	}
}

func (extension scyllaCutoverCatalogExtension) receiptDigests(cutoverSHA256 string) (cutoverReportReceipts, error) {
	receipts := cutoverReportReceipts{cutover: cutoverSHA256}
	var err error
	if extension.appliedVersion() >= scyllaCutoverBusinessDomainVersion {
		receipts.directory, err = hashMySQLScyllaReport(extension.directoryReceipt(cutoverSHA256))
		if err != nil {
			return receipts, err
		}
	}
	if extension.appliedVersion() >= scyllaCutoverBusinessScopeVersion {
		receipts.scope, err = hashMySQLScyllaReport(extension.scopeReceipt(cutoverSHA256, receipts.directory))
		if err != nil {
			return receipts, err
		}
	}
	if extension.appliedVersion() >= scyllaCutoverInsightVersion {
		receipts.insight, err = hashMySQLScyllaReport(extension.insightReceipt(cutoverSHA256, receipts.scope))
		if err != nil {
			return receipts, err
		}
	}
	if extension.appliedVersion() >= scyllaCutoverNativeReportVersion {
		receipts.nativeReport, err = hashMySQLScyllaReport(extension.nativeReportReceipt(cutoverSHA256, receipts.insight))
	}
	return receipts, err
}

func (extension scyllaCutoverCatalogExtension) checkBatches(plan []catalogMigration, receipts cutoverReportReceipts) error {
	for _, row := range extension.records {
		prior := receipts.predecessor(row.version)
		batch, err := cutoverBusinessDomainBatch(prior, plan[row.version-1].Migration)
		if !validMySQLHistorySHA256(prior) || err != nil || row.batch != batch {
			return errors.New("ScyllaDB report catalog belongs to a different verified migration batch")
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) verifyCutoverBusinessReportCatalog(ctx context.Context, cutoverSHA256, receiptSHA256 string) (scyllaProjectCutoverCatalog, scyllaCutoverCatalogExtension, error) {
	var zero scyllaProjectCutoverCatalog
	var none scyllaCutoverCatalogExtension
	plan, err := readCutoverRunFamilyPlan()
	if err != nil {
		return zero, none, err
	}
	base, extension, err := target.readCutoverBusinessReportState(ctx, plan)
	version := extension.appliedVersion()
	if err != nil || !isCutoverBusinessReportVersion(version) || version == scyllaProjectCutoverCatalogVersion ||
		len(extension.records) != version-scyllaProjectCutoverCatalogVersion {
		return zero, none, errors.New("ScyllaDB cutover requires an applied and independently verified report catalog")
	}
	receipts, err := extension.receiptDigests(cutoverSHA256)
	if err != nil || extension.checkBatches(plan, receipts) != nil {
		return zero, none, errors.New("ScyllaDB report catalog was installed for another cutover")
	}
	observed := receipts.directory
	switch version {
	case scyllaCutoverBusinessScopeVersion:
		observed = receipts.scope
	case scyllaCutoverInsightVersion:
		observed = receipts.insight
	case scyllaCutoverNativeReportVersion:
		observed = receipts.nativeReport
	case scyllaCutoverRunFamilyVersion:
		observed, err = hashMySQLScyllaReport(extension.runFamilyReceipt(cutoverSHA256, receipts.nativeReport))
	}
	if err != nil || observed != receiptSHA256 {
		return zero, none, errors.New("ScyllaDB report catalog differs from the independently verified receipt")
	}
	extension.target = version
	return base, extension, nil
}

func isCutoverBusinessReportVersion(version int) bool {
	return version == scyllaProjectCutoverCatalogVersion || version == scyllaCutoverBusinessDomainVersion ||
		version == scyllaCutoverBusinessScopeVersion || version == scyllaCutoverInsightVersion ||
		version == scyllaCutoverNativeReportVersion || version == scyllaCutoverRunFamilyVersion
}
