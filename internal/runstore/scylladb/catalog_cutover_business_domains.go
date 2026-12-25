// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const scyllaCutoverBusinessDomainVersion = scyllaProjectCutoverCatalogVersion + 1

type scyllaCutoverCatalogExtension struct {
	enabled bool
	record  catalogRecord
	tableID gocql.UUID
}

// MySQLScyllaCutoverBusinessDomainReceipt binds the first additive report
// release to the prior authorization and to the physical directory table.
type MySQLScyllaCutoverBusinessDomainReceipt struct {
	Kind                  string                     `json:"kind"`
	VerifiedCutoverSHA256 string                     `json:"verifiedCutoverSha256"`
	Release               executionstorage.Migration `json:"release"`
	StartedAt             string                     `json:"startedAt"`
	TableID               gocql.UUID                 `json:"tableId"`
}

func readCutoverBusinessDomainPlan() ([]catalogMigration, error) {
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return nil, err
	}
	return appendBusinessDomainCatalogRelease(plan)
}

func (target *mySQLScyllaTarget) readCutoverBusinessDomainState(ctx context.Context, plan []catalogMigration) (scyllaProjectCutoverCatalog, scyllaCutoverCatalogExtension, error) {
	var zero scyllaProjectCutoverCatalog
	var extension scyllaCutoverCatalogExtension
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if err := db.checkKeyspace(ctx); err != nil {
		return zero, extension, err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil {
		return zero, extension, err
	}
	audit := state.audit
	if audit.Version < scyllaProjectCutoverCatalogVersion {
		return zero, extension, errors.New("ScyllaDB report directory requires the fully installed v29 authority")
	}
	base := audit
	base.Version = scyllaProjectCutoverCatalogVersion
	base.History = audit.History[:base.Version]
	base.Attempts = nil
	catalog, err := target.readCutoverCatalogState(ctx, db, plan, base, false)
	if err != nil {
		return zero, extension, err
	}
	extension.enabled = true
	if audit.Version == base.Version && len(audit.Attempts) == 0 {
		return catalog, extension, nil
	}
	step := plan[scyllaCutoverBusinessDomainVersion-1]
	row, err := db.serialRecord(ctx, step.Version)
	if err != nil || row.version != step.Version || row.filename != step.Filename || row.digest != step.SHA256 ||
		!validMySQLHistorySHA256(row.batch) || row.startedAt.IsZero() {
		return zero, scyllaCutoverCatalogExtension{}, errors.New("ScyllaDB report directory has an invalid serial release record")
	}
	if audit.Version == step.Version {
		applied := audit.History[step.Version-1]
		if row.state != catalogApplied || row.batch != applied.BatchID || row.appliedAt.Before(row.startedAt) || catalogTime(row.appliedAt) != applied.Applied {
			return zero, scyllaCutoverCatalogExtension{}, errors.New("ScyllaDB report directory serial application differs from its audit")
		}
	} else if len(audit.Attempts) != 1 || row.state != catalogPrepared || !row.appliedAt.IsZero() ||
		row.batch != audit.Attempts[0].BatchID || catalogTime(row.startedAt) != audit.Attempts[0].StartedAt {
		return zero, scyllaCutoverCatalogExtension{}, errors.New("ScyllaDB report directory serial preparation differs from its audit")
	}
	extension.record = row
	present, err := db.checkTable(ctx, step.tables[0])
	if err != nil || !present && row.state == catalogApplied {
		return zero, scyllaCutoverCatalogExtension{}, errors.New("ScyllaDB report directory does not match its audited table")
	}
	if present {
		extension.tableID, err = target.handoffTableID(ctx, db.keyspace, businessDomainTable)
		if err != nil {
			return zero, scyllaCutoverCatalogExtension{}, err
		}
	}
	return catalog, extension, nil
}

func (extension scyllaCutoverCatalogExtension) receipt(verifiedCutoverSHA256 string) MySQLScyllaCutoverBusinessDomainReceipt {
	row := extension.record
	return MySQLScyllaCutoverBusinessDomainReceipt{Kind: "scylladb-cutover-business-domain-catalog",
		VerifiedCutoverSHA256: verifiedCutoverSHA256, Release: executionstorage.Migration{Version: row.version,
			Filename: row.filename, SHA256: row.digest, BatchID: row.batch, Applied: catalogTime(row.appliedAt)},
		StartedAt: catalogTime(row.startedAt), TableID: extension.tableID}
}

func cutoverBusinessDomainBatch(verifiedCutoverSHA256 string, release executionstorage.Migration) (string, error) {
	return hashMySQLScyllaReport(struct {
		Kind    string                     `json:"kind"`
		Prior   string                     `json:"verifiedCutoverSha256"`
		Release executionstorage.Migration `json:"release"`
	}{"scylladb-cutover-business-domain-install", verifiedCutoverSHA256, release})
}

func (target *mySQLScyllaTarget) verifyCutoverBusinessDomainCatalog(ctx context.Context, cutoverSHA256, receiptSHA256 string) (scyllaProjectCutoverCatalog, scyllaCutoverCatalogExtension, error) {
	var zero scyllaProjectCutoverCatalog
	var none scyllaCutoverCatalogExtension
	plan, err := readCutoverBusinessDomainPlan()
	if err != nil {
		return zero, none, err
	}
	base, extension, err := target.readCutoverBusinessDomainState(ctx, plan)
	if err != nil || extension.record.state != catalogApplied || extension.tableID == (gocql.UUID{}) {
		return zero, none, errors.New("ScyllaDB cutover requires the applied business domain directory")
	}
	step := plan[scyllaCutoverBusinessDomainVersion-1]
	batch, err := cutoverBusinessDomainBatch(cutoverSHA256, step.Migration)
	if err != nil || extension.record.batch != batch {
		return zero, none, errors.New("ScyllaDB business domain directory was installed for another cutover")
	}
	digest, err := hashMySQLScyllaReport(extension.receipt(cutoverSHA256))
	if err != nil || digest != receiptSHA256 {
		return zero, none, errors.New("ScyllaDB business domain directory differs from the independently verified receipt")
	}
	return base, extension, nil
}
