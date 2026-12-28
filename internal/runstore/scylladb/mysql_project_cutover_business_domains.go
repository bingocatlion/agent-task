// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/gocql/gocql"
)

// MaintainMySQLScyllaCutoverBusinessDomains installs or independently verifies
// the original v30 directory under the offline v29 cutover authority.
func MaintainMySQLScyllaCutoverBusinessDomains(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverBusinessDomainReceipt, error) {
	state, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole,
		verifiedCutoverSHA256, "", scyllaCutoverBusinessDomainVersion, original, returned, nil)
	if err != nil {
		return MySQLScyllaCutoverBusinessDomainReceipt{}, err
	}
	return state.directoryReceipt(verifiedCutoverSHA256), nil
}

// MaintainMySQLScyllaCutoverBusinessScope advances an independently verified
// v30 directory through the v33 project and Issue inventories. Omitting the
// administrator password enables the independent, read-only verification.
func MaintainMySQLScyllaCutoverBusinessScope(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256, verifiedDirectorySHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverBusinessScopeReceipt, error) {
	if !validMySQLHistorySHA256(verifiedDirectorySHA256) {
		return MySQLScyllaCutoverBusinessScopeReceipt{}, errors.New("ScyllaDB report scope requires the independently verified v30 directory receipt")
	}
	state, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole,
		verifiedCutoverSHA256, verifiedDirectorySHA256, scyllaCutoverBusinessScopeVersion, original, returned, nil)
	if err != nil {
		return MySQLScyllaCutoverBusinessScopeReceipt{}, err
	}
	return state.scopeReceipt(verifiedCutoverSHA256, verifiedDirectorySHA256), nil
}

// MaintainMySQLScyllaCutoverInsight installs or independently verifies v34–v38
// without publishing frozen MySQL source credentials into the live registry.
func MaintainMySQLScyllaCutoverInsight(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256, verifiedScopeSHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverInsightReceipt, error) {
	if !validMySQLHistorySHA256(verifiedScopeSHA256) {
		return MySQLScyllaCutoverInsightReceipt{}, errors.New("ScyllaDB Insight requires the independently verified v33 scope receipt")
	}
	state, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole,
		verifiedCutoverSHA256, verifiedScopeSHA256, scyllaCutoverInsightVersion, original, returned, nil)
	if err != nil {
		return MySQLScyllaCutoverInsightReceipt{}, err
	}
	return state.insightReceipt(verifiedCutoverSHA256, verifiedScopeSHA256), nil
}

// MaintainMySQLScyllaCutoverNativeReport verifies the v38 predecessor before
// installing or independently checking the native v39–v42 report catalogs.
func MaintainMySQLScyllaCutoverNativeReport(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256, verifiedInsightSHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverNativeReportReceipt, error) {
	if !validMySQLHistorySHA256(verifiedInsightSHA256) {
		return MySQLScyllaCutoverNativeReportReceipt{}, errors.New("ScyllaDB native report catalog requires the independently verified v38 Insight receipt")
	}
	state, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole,
		verifiedCutoverSHA256, verifiedInsightSHA256, scyllaCutoverNativeReportVersion, original, returned, nil)
	if err != nil {
		return MySQLScyllaCutoverNativeReportReceipt{}, err
	}
	return state.nativeReportReceipt(verifiedCutoverSHA256, verifiedInsightSHA256), nil
}

// MaintainMySQLScyllaCutoverRunFamily binds the nested execution catalog to the
// independently verified report release and the original cutover authority.
func MaintainMySQLScyllaCutoverRunFamily(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256, verifiedNativeReportSHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverRunFamilyReceipt, error) {
	if !validMySQLHistorySHA256(verifiedNativeReportSHA256) {
		return MySQLScyllaCutoverRunFamilyReceipt{}, errors.New("ScyllaDB run family catalog requires the independently verified v42 report receipt")
	}
	state, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole,
		verifiedCutoverSHA256, verifiedNativeReportSHA256, scyllaCutoverRunFamilyVersion, original, returned, nil)
	if err != nil {
		return MySQLScyllaCutoverRunFamilyReceipt{}, err
	}
	return state.runFamilyReceipt(verifiedCutoverSHA256, verifiedNativeReportSHA256), nil
}

type cutoverOfflineCatalogCheck func(context.Context, *mySQLScyllaTarget, scyllaCutoverCatalogExtension, cutoverFrozenSQLSources, func(context.Context, scyllaCutoverCatalogExtension) error) error

func maintainMySQLScyllaCutoverBusinessReport(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, cutoverSHA256, predecessorSHA256 string, version int, original, returned *sql.DB,
	readOffline cutoverOfflineCatalogCheck,
) (scyllaCutoverCatalogExtension, error) {
	return withCutoverBusinessReportMaintenance(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		predecessorSHA256, version, original, returned, false, readOffline)
}

func withCutoverBusinessReportMaintenance(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, cutoverSHA256, predecessorSHA256 string, version int, original, returned *sql.DB,
	allowFamilyReturnFence bool, readOffline cutoverOfflineCatalogCheck,
) (scyllaCutoverCatalogExtension, error) {
	var none scyllaCutoverCatalogExtension
	if candidate.validateIdentity() != nil || original == nil || returned == nil || original == returned ||
		!mySQLStageRolePattern.MatchString(auditorRole) || !mySQLStageRolePattern.MatchString(apiRole) || auditorRole == apiRole ||
		auditorPassword == "" || candidate.Administrator.Password == auditorPassword || !validMySQLHistorySHA256(cutoverSHA256) {
		return none, errors.New("ScyllaDB report catalog maintenance requires a bound auditor, API role, cutover digest and both frozen MySQL stores")
	}
	plan, err := readCutoverRunFamilyPlan()
	if err != nil {
		return none, err
	}
	plan = plan[:version]
	install := candidate.Administrator.Password != ""
	cfg := candidate.Administrator
	if !install {
		cfg.Username, cfg.Password = auditorRole, auditorPassword
	}
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		return none, errors.New("ScyllaDB report catalog maintenance connection failed")
	}
	defer session.Close()
	target := &mySQLScyllaTarget{candidate: candidate, admin: session, runs: versionedRunsRepo(session, cfg.Keyspace, catalogMySQLIssueDispatchVersion), allowFamilyReturnFence: allowFamilyReturnFence}
	catalog, state, err := target.readCutoverBusinessReportState(ctx, plan)
	if err != nil {
		return none, err
	}
	receipts, err := state.receiptDigests(cutoverSHA256)
	if err != nil {
		return none, err
	}
	if version != scyllaCutoverBusinessDomainVersion && receipts.predecessor(version) != predecessorSHA256 {
		return none, errors.New("ScyllaDB report catalog predecessor differs from the independently verified receipt")
	}
	if err := state.checkBatches(plan, receipts); err != nil {
		return none, err
	}
	evidence, err := target.loadCutoverEvidence(ctx, catalog, auditorRole, auditorPassword, cutoverSHA256, apiRole, "api")
	if err != nil {
		return none, err
	}
	evidence.verifyReportRuns = version >= scyllaCutoverNativeReportVersion
	db := catalogDB{session: session, keyspace: cfg.Keyspace}
	err = target.withCutoverEvidence(ctx, original, returned, evidence, func(ctx context.Context, imports cutoverReportRunPartition, sources cutoverFrozenSQLSources, recheck func(context.Context, scyllaCutoverCatalogExtension) error) error {
		if err := recheck(ctx, state); err != nil {
			return err
		}
		if (!install || allowFamilyReturnFence) && state.appliedVersion() != len(plan) {
			return errors.New("ScyllaDB report catalog verification requires every planned release applied")
		}
		for _, step := range plan[state.appliedVersion():] {
			batch, err := cutoverBusinessDomainBatch(receipts.predecessor(step.Version), step.Migration)
			if err != nil {
				return err
			}
			state, err = target.applyCutoverBusinessReportRelease(ctx, db, plan, step, batch, state, imports, recheck)
			if err != nil {
				return err
			}
		}
		if version >= scyllaCutoverBusinessScopeVersion {
			if err := db.verifyBusinessReportProjects(ctx); err != nil {
				return err
			}
			if err := db.verifyBusinessReportIssues(ctx); err != nil {
				return err
			}
		}
		if version >= scyllaCutoverInsightVersion {
			if err := db.verifyInsightProjectHistory(ctx); err != nil {
				return err
			}
		}
		if version >= scyllaCutoverNativeReportVersion {
			if imports == nil {
				return errBusinessReportRunCatalog
			}
			if err := db.scanNativeMRDiscovery(ctx, false); err != nil {
				return err
			}
			if err := db.verifyBusinessReportRunsFor(ctx, version, imports); err != nil {
				return err
			}
		}
		if readOffline != nil {
			if err := readOffline(ctx, target, state, sources, recheck); err != nil {
				return err
			}
		}
		return recheck(ctx, state)
	}, func(ctx context.Context) error {
		if err := target.checkCutoverBusinessDomainMaintenance(ctx, evidence.decision, install); err != nil {
			return err
		}
		return db.requireExecutionOffline(ctx, "cutover report catalog")
	})
	if err != nil {
		return none, err
	}
	return state, nil
}

func (target *mySQLScyllaTarget) applyCutoverBusinessReportRelease(ctx context.Context, db catalogDB,
	plan []catalogMigration, step catalogMigration, batch string, state scyllaCutoverCatalogExtension, imports cutoverReportRunPartition,
	recheck func(context.Context, scyllaCutoverCatalogExtension) error,
) (scyllaCutoverCatalogExtension, error) {
	var none scyllaCutoverCatalogExtension
	checkFamilyTransition := isRunFamilyChildrenRelease(step.Migration) || isRunFamilyHandoffRelease(step.Migration)
	if checkFamilyTransition {
		if err := db.requireEmptyRunFamilies(ctx); err != nil {
			return none, err
		}
	}
	position := step.Version - scyllaCutoverBusinessDomainVersion
	stable := slices.Clone(state.records[:position])
	var row catalogRecord
	if len(state.records) == position {
		var err error
		row, err = db.prepareWithBatch(ctx, step, batch)
		if err != nil {
			return none, err
		}
		state.records = append(state.records, row)
	} else {
		row = state.records[position]
	}
	if row.state != catalogPrepared || row.batch != batch {
		return none, errors.New("ScyllaDB report catalog preparation belongs to another phase or batch")
	}
	if err := recheck(ctx, state); err != nil {
		return none, err
	}
	if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
		return none, err
	}
	_, prepared, err := target.readCutoverBusinessReportState(ctx, plan)
	if err != nil || !slices.Equal(prepared.records, state.records) || !retainsCutoverReportTables(state.tables, prepared.tables, step.tables) {
		return none, errors.New("ScyllaDB report catalog changed during schema installation")
	}
	if err := recheck(ctx, prepared); err != nil {
		return none, err
	}
	if checkFamilyTransition {
		if err := db.requireEmptyRunFamilies(ctx); err != nil {
			return none, err
		}
	}
	switch {
	case isBusinessReportProjectCatalogRelease(step.Migration):
		if err := db.populateBusinessReportProjects(ctx); err != nil {
			return none, err
		}
	case isBusinessReportIssueCatalogRelease(step.Migration):
		if err := db.populateBusinessReportIssues(ctx); err != nil {
			return none, err
		}
	case isInsightSourceHistoryCatalogRelease(step.Migration):
		if err := db.initializeInsightSourceHistory(ctx); err != nil {
			return none, err
		}
	case isInsightProjectHistoryCatalogRelease(step.Migration):
		if err := db.populateInsightProjectHistory(ctx); err != nil {
			return none, err
		}
	case isNativeMRDiscoveryCatalogRelease(step.Migration):
		if err := db.populateNativeMRDiscovery(ctx); err != nil {
			return none, err
		}
	case isBusinessReportRunCatalogRelease(step.Migration):
		if imports == nil {
			return none, errBusinessReportRunCatalog
		}
		if err := db.populateBusinessReportRunsFor(ctx, step.Version, imports); err != nil {
			return none, err
		}
	}
	if err := recheck(ctx, prepared); err != nil {
		return none, err
	}
	if err := db.seal(ctx, row); err != nil {
		return none, err
	}
	_, applied, err := target.readCutoverBusinessReportState(ctx, plan)
	if err != nil || len(applied.records) != position+1 || !slices.Equal(applied.records[:position], stable) || !slices.Equal(applied.tables, prepared.tables) {
		return none, errors.New("ScyllaDB report catalog changed while sealing its release")
	}
	row.state, row.appliedAt = catalogApplied, applied.records[position].appliedAt
	if applied.records[position] != row {
		return none, errors.New("ScyllaDB report catalog applied receipt differs from its preparation")
	}
	return applied, recheck(ctx, applied)
}

func retainsCutoverReportTables(before, after []MySQLScyllaCutoverTable, created []catalogTable) bool {
	for _, table := range before {
		if !slices.Contains(after, table) {
			return false
		}
	}
	for _, table := range after {
		if !slices.Contains(before, table) && !slices.ContainsFunc(created, func(expected catalogTable) bool { return expected.name == table.Name }) {
			return false
		}
	}
	return true
}

func (target *mySQLScyllaTarget) checkCutoverBusinessDomainMaintenance(ctx context.Context, decision MySQLScyllaCutoverDecision, install bool) error {
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	admin, auditor := target.candidate.Administrator.Username, target.handoff.returnAuditor
	checkInventory := func() error {
		rows, err := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter().SliceMap()
		if err != nil {
			return err
		}
		locked := map[string]bool{decision.Plan.APIRole: true, decision.Plan.WorkerRole: true}
		maintenance := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			name, _ := row["role"].(string)
			if locked[name] {
				if row["super"] != false || row["login"] != false {
					return errors.New("ScyllaDB report directory requires both runtime logins disabled")
				}
				delete(locked, name)
				continue
			}
			if name == admin {
				if row["login"] != install {
					return errors.New("ScyllaDB report directory requires the administrator login only during installation")
				}
				row["login"] = false
			}
			maintenance = append(maintenance, row)
		}
		if len(locked) != 0 || !target.validCutoverMaintenanceInventory(maintenance, scyllaCutoverVerify, decision.DecisionRole) {
			return errors.New("ScyllaDB report directory requires the exact offline cutover role inventory")
		}
		return nil
	}
	if err := checkInventory(); err != nil {
		return err
	}
	if err := target.checkReturnAuditorGrants(ctx, auditor); err != nil {
		return err
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if username != auditor && !(install && username == admin) {
			return errors.Join(errors.New("ScyllaDB report directory requires all runtime and unrelated clients to drain"), clients.Close())
		}
	}
	if err := clients.Close(); err != nil {
		return err
	}
	return checkInventory()
}
