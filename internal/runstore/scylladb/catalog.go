// SPDX-License-Identifier: GPL-3.0-only

// Package scylladb owns execution storage in a dedicated ScyllaDB keyspace.
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

var errCatalogChanging = errors.New("ScyllaDB execution catalog changed during inspection")

type catalogInspection struct {
	audit      executionstorage.Audit
	hasHistory bool
}

// AuditCatalog inspects an explicitly provisioned keyspace without creating
// a table or mutating any audit row. An empty catalog reports pending versions.
func AuditCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	if audit, ok := cutoverRuntimeAudit(ctx, session, keyspace); ok {
		return audit, nil
	}
	db, plan, audit, err := catalogConfiguration(ctx, session, keyspace)
	if err != nil {
		return audit, err
	}
	state, err := db.inspect(ctx, plan)
	return state.audit, err
}

// ApplyCatalog explicitly installs or advances the schema. Initialize permits
// creating the marked ledger in an empty keyspace. Every other DDL statement
// requires a durable prepared receipt for the embedded CQL that owns it.
func ApplyCatalog(ctx context.Context, session *gocql.Session, keyspace string, initialize bool) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, initialize, "")
}

// ApplyCatalogWithMySQLIssueDispatch advances an existing dedicated candidate
// to the Issue dispatch import catalog while the execution Worker is offline.
func ApplyCatalogWithMySQLIssueDispatch(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, mysqlIssueDispatchCatalogFile)
}

// ApplyBusinessDomainCatalog installs the business domain tables on a current
// ordinary or Issue import catalog while the execution Worker is offline.
func ApplyBusinessDomainCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, businessDomainCatalogSuffix)
}

// ApplyBusinessDomainAssignmentCatalog advances a current business domain
// directory while execution writers are offline.
func ApplyBusinessDomainAssignmentCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, businessDomainAssignmentCatalogSuffix)
}

// ApplyBusinessReportProjectCatalog verifies existing project authority before
// sealing the report catalog. All project writers, including API processes and
// maintenance commands, must be stopped until the new catalog is applied.
func ApplyBusinessReportProjectCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, businessReportProjectCatalogSuffix)
}

// ApplyBusinessReportIssueCatalog backfills native Issue heads and checks all
// project ledgers offline. Stop API processes, Workers and maintenance writers
// until the upgrade is sealed and all writers can publish the new ledger.
func ApplyBusinessReportIssueCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, businessReportIssueCatalogSuffix)
}

// ApplyInsightSourcesCatalog installs the optional source authority. It adds
// no execution observations and does not enable Insight intake or reporting.
// Stop execution API and Worker processes before advancing the audit history.
func ApplyInsightSourcesCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, insightSourcesCatalogSuffix)
}

// ApplyInsightExecutionWriteCatalog enables only the internal append-only
// write capability. Stop execution processes before advancing the audit history.
func ApplyInsightExecutionWriteCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, insightExecutionWriteCatalogSuffix)
}

// ApplyInsightSourceHistoryCatalog establishes per-source history coverage
// offline. Stop all writers, including maintenance observation imports.
func ApplyInsightSourceHistoryCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, insightSourceHistoryCatalogSuffix)
}

// ApplyInsightProjectHistoryCatalog verifies and records the project sources.
// All execution APIs, Workers, and maintenance writers must be stopped until
// this migration is sealed and every writer understands the new roster.
func ApplyInsightProjectHistoryCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, insightProjectHistoryCatalogSuffix)
}

// ApplyInsightManagementCatalog installs the authority guards. Stop execution
// API, Worker, and maintenance writers until all writers use the new release.
func ApplyInsightManagementCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, insightManagementCatalogSuffix)
}

// ApplyNativeMRObservationsCatalog installs durable provider receipts. It does
// not use existing Issue links or imported rows to guess provider coverage.
func ApplyNativeMRObservationsCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, nativeMRObservationsCatalogSuffix)
}

// ApplyNativeMRDiscoveryCatalog stages original native dispatches offline
// before future dispatch writers are required to publish candidates.
func ApplyNativeMRDiscoveryCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, nativeMRDiscoveryCatalogSuffix)
}

// ApplyBusinessReportRunCatalog certifies Run command membership. Stop all
// execution and maintenance writers until the new roster is sealed.
func ApplyBusinessReportRunCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, businessReportRunCatalogSuffix)
}

// ApplyNativeMRTrackerCatalog installs the provider authority witness. Legacy
// MR receipts remain readable and must be observed again for Tracker use.
func ApplyNativeMRTrackerCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, nativeMRTrackerCatalogSuffix)
}

// ApplyRunFamilyExecutionCatalog advances the audited native MR Tracker catalog
// to root-owned nested execution. Stop all execution writers during the upgrade.
func ApplyRunFamilyExecutionCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	var audit executionstorage.Audit
	for _, phase := range []string{workflowReferenceCatalogSuffix, runFamilyCatalogSuffix, runFamilyChildrenSuffix, runFamilyHandoffSuffix} {
		var err error
		audit, err = applyCatalog(ctx, session, keyspace, false, phase)
		if err != nil {
			return audit, err
		}
	}
	return audit, nil
}

// ApplyPackedFixedAdmissionCatalog prepares the columns for the packed queue
// while all execution writers are offline. It never activates any Runner.
func ApplyPackedFixedAdmissionCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	return applyCatalog(ctx, session, keyspace, false, packedFixedAdmissionCatalogSuffix)
}

func applyCatalog(ctx context.Context, session *gocql.Session, keyspace string, initialize bool, extension string) (executionstorage.Audit, error) {
	db, plan, audit, err := catalogConfiguration(ctx, session, keyspace)
	if err != nil {
		return audit, err
	}
	switch extension {
	case mysqlIssueDispatchCatalogFile:
		if len(plan) < catalogMySQLIssueDispatchVersion {
			plan, err = readMySQLIssueDispatchCatalogPlan(plan)
		} else if plan[catalogMySQLIssueDispatchVersion-1].Filename != mysqlIssueDispatchCatalogFile {
			return audit, errors.New("ScyllaDB Issue dispatch import requires its dedicated catalog lineage")
		}
	case businessDomainCatalogSuffix:
		if last := plan[len(plan)-1].Migration; !isBusinessDomainCatalogRelease(last) &&
			!isBusinessDomainAssignmentCatalogRelease(last) && !hasBusinessReportProjectCatalogRelease(last) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB business domains require a fully upgraded execution catalog")
			}
			plan, err = extendBusinessDomainCatalogPlan(plan)
		}
	case businessDomainAssignmentCatalogSuffix:
		if last := plan[len(plan)-1].Migration; !isBusinessDomainAssignmentCatalogRelease(last) && !hasBusinessReportProjectCatalogRelease(last) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB business domain assignments require a fully upgraded directory")
			}
			plan, err = extendBusinessDomainAssignmentCatalogPlan(plan)
		}
	case businessReportProjectCatalogSuffix:
		if !hasBusinessReportProjectCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB business report project catalog requires a fully upgraded assignment catalog")
			}
			plan, err = extendBusinessReportProjectCatalogPlan(plan)
		}
	case businessReportIssueCatalogSuffix:
		if !hasBusinessReportIssueCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB business report Issue catalog requires a fully upgraded project catalog")
			}
			plan, err = extendBusinessReportIssueCatalogPlan(plan)
		}
	case insightSourcesCatalogSuffix:
		if !hasInsightSourcesCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB Insight sources require a fully upgraded Issue catalog")
			}
			plan, err = extendInsightSourcesCatalogPlan(plan)
		}
	case insightExecutionWriteCatalogSuffix:
		if !hasInsightExecutionWriteCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB Insight execution writes require a fully upgraded source catalog")
			}
			plan, err = extendInsightExecutionWriteCatalogPlan(plan)
		}
	case insightSourceHistoryCatalogSuffix:
		if !hasInsightSourceHistoryCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB Insight history requires a fully upgraded execution writer catalog")
			}
			plan, err = extendInsightSourceHistoryCatalogPlan(plan)
		}
	case insightProjectHistoryCatalogSuffix:
		if !hasInsightProjectHistoryCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB Insight project history requires a fully upgraded source history catalog")
			}
			plan, err = extendInsightProjectHistoryCatalogPlan(plan)
		}
	case insightManagementCatalogSuffix:
		if !hasInsightManagementCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB Insight management requires a fully upgraded project history catalog")
			}
			plan, err = extendInsightManagementCatalogPlan(plan)
		}
	case nativeMRObservationsCatalogSuffix:
		if !hasNativeMRObservationsCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB native MR observations require a fully upgraded Insight management catalog")
			}
			plan, err = extendNativeMRObservationsCatalogPlan(plan)
		}
	case nativeMRDiscoveryCatalogSuffix:
		if !hasNativeMRDiscoveryCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB native MR discovery requires the fully upgraded native observation catalog")
			}
			plan, err = extendNativeMRDiscoveryCatalogPlan(plan)
		}
	case businessReportRunCatalogSuffix:
		if !hasBusinessReportRunCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB business report Run catalog requires fully upgraded native MR discovery")
			}
			plan, err = extendBusinessReportRunCatalogPlan(plan)
		}
	case nativeMRTrackerCatalogSuffix:
		if !hasNativeMRTrackerCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB native MR tracker requires the fully upgraded project Run catalog")
			}
			plan, err = extendNativeMRTrackerCatalogPlan(plan)
		}
	case workflowReferenceCatalogSuffix:
		if !hasWorkflowReferenceCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB workflow references require a fully upgraded native MR tracker catalog")
			}
			plan, err = extendWorkflowReferenceCatalogPlan(plan)
		}
	case runFamilyCatalogSuffix:
		if !hasRunFamilyCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB run families require a fully upgraded workflow reference catalog")
			}
			plan, err = extendRunFamilyCatalogPlan(plan)
		}
	case runFamilyChildrenSuffix:
		if !hasRunFamilyChildrenRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB child lookup requires a fully upgraded run family catalog")
			}
			plan, err = extendRunFamilyChildrenPlan(plan)
		}
	case runFamilyHandoffSuffix:
		if !hasRunFamilyHandoffRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB run family handoff requires a fully upgraded child lookup catalog")
			}
			plan, err = extendRunFamilyHandoffPlan(plan)
		}
	case packedFixedAdmissionCatalogSuffix:
		if !isPackedFixedAdmissionCatalogRelease(plan[len(plan)-1].Migration) {
			state, inspectErr := db.inspect(ctx, plan)
			if inspectErr != nil {
				return state.audit, inspectErr
			}
			if state.audit.Version != len(plan) {
				return state.audit, errors.New("ScyllaDB packed fixed admission requires a fully upgraded run family handoff catalog")
			}
			plan, err = extendPackedFixedAdmissionCatalogPlan(plan)
			if err != nil {
				return state.audit, err
			}
		}
	}
	if err != nil {
		return audit, err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil {
		return state.audit, err
	}
	if state.audit.Version >= catalogWorkerRuntimeVersion && state.audit.Version < catalogIssueCalendarVersion {
		// Check before preparing any release on the path to the calendar.
		if err := db.requireExecutionOffline(ctx, "Issue calendar"); err != nil {
			return state.audit, err
		}
	}
	if !state.hasHistory {
		if !initialize {
			return state.audit, errors.New("ScyllaDB execution catalog is uninitialized; run database initialization first")
		}
		if err := db.ensureTable(ctx, plan[0].tables[0], plan[0].statements[0]); err != nil {
			return state.audit, err
		}
		state, err = db.inspect(ctx, plan)
		if err != nil {
			return state.audit, err
		}
	}
	for state.audit.Version < len(plan) {
		step := plan[state.audit.Version]
		var exclusiveUpgrade string
		switch step.Version {
		case catalogIssueCalendarVersion:
			exclusiveUpgrade = "Issue calendar"
		case catalogProjectAutoVersion:
			exclusiveUpgrade = "project automatic assignment"
		case catalogMySQLRunHistoryVersion, catalogMySQLProjectStageVersion, catalogMySQLHandoffVersion:
			exclusiveUpgrade = "historical MySQL dispatch identities"
		}
		if step.Filename == mysqlIssueDispatchCatalogFile {
			exclusiveUpgrade = "historical MySQL Issue dispatch ledger"
		} else if isBusinessDomainCatalogRelease(step.Migration) {
			exclusiveUpgrade = "business domain catalog"
		} else if isBusinessDomainAssignmentCatalogRelease(step.Migration) {
			exclusiveUpgrade = "business domain assignments"
		} else if isBusinessReportProjectCatalogRelease(step.Migration) {
			exclusiveUpgrade = "business report project catalog"
		} else if isBusinessReportIssueCatalogRelease(step.Migration) {
			exclusiveUpgrade = "business report Issue catalog"
		} else if isInsightSourcesCatalogRelease(step.Migration) {
			exclusiveUpgrade = "Insight sources"
		} else if isInsightExecutionWriteCatalogRelease(step.Migration) {
			exclusiveUpgrade = "Insight execution writes"
		} else if isInsightSourceHistoryCatalogRelease(step.Migration) {
			exclusiveUpgrade = "Insight source history"
		} else if isInsightProjectHistoryCatalogRelease(step.Migration) {
			exclusiveUpgrade = "Insight project history"
		} else if isInsightManagementCatalogRelease(step.Migration) {
			exclusiveUpgrade = "Insight management"
		} else if isNativeMRObservationsCatalogRelease(step.Migration) {
			exclusiveUpgrade = "native MR observations"
		} else if isNativeMRDiscoveryCatalogRelease(step.Migration) {
			exclusiveUpgrade = "native MR discovery"
		} else if isBusinessReportRunCatalogRelease(step.Migration) {
			exclusiveUpgrade = "business report Run catalog"
		} else if isNativeMRTrackerCatalogRelease(step.Migration) {
			exclusiveUpgrade = "native MR tracker"
		} else if isWorkflowReferenceCatalogRelease(step.Migration) {
			exclusiveUpgrade = "workflow reference fence"
		} else if isRunFamilyCatalogRelease(step.Migration) {
			exclusiveUpgrade = "run family authority"
		} else if isRunFamilyChildrenRelease(step.Migration) {
			exclusiveUpgrade = "run family child lookup"
		} else if isRunFamilyHandoffRelease(step.Migration) {
			exclusiveUpgrade = "run family handoff"
		} else if isPackedFixedAdmissionCatalogRelease(step.Migration) {
			exclusiveUpgrade = "packed fixed admission"
		}
		if exclusiveUpgrade != "" {
			if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
				return state.audit, err
			}
		}
		if isBusinessReportRunCatalogRelease(step.Migration) || isNativeMRTrackerCatalogRelease(step.Migration) {
			if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err != nil {
				return state.audit, errors.Join(errBusinessReportRunCatalog, err)
			}
		}
		if isRunFamilyChildrenRelease(step.Migration) || isRunFamilyHandoffRelease(step.Migration) {
			if err := db.requireEmptyRunFamilies(ctx); err != nil {
				return state.audit, err
			}
		}
		row, err := db.prepare(ctx, step)
		if err != nil {
			return state.audit, err
		}
		state, err = db.inspect(ctx, plan)
		if err != nil {
			return state.audit, err
		}
		if state.audit.Version >= step.Version {
			continue // another operator confirmed the same immutable migration
		}
		if len(state.audit.Attempts) != 1 || state.audit.Attempts[0].BatchID != row.batch || row.filename != step.Filename ||
			row.digest != step.SHA256 || row.state != catalogPrepared {
			return state.audit, fmt.Errorf("ScyllaDB execution migration %d lacks its prepared audit receipt", step.Version)
		}
		if exclusiveUpgrade != "" {
			// A retiring Worker could have registered between preflight and the
			// prepared receipt. Refuse physical migration while it is still live.
			if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
				return state.audit, err
			}
		}
		if isRunFamilyChildrenRelease(step.Migration) || isRunFamilyHandoffRelease(step.Migration) {
			if err := db.requireEmptyRunFamilies(ctx); err != nil {
				return state.audit, err
			}
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			// Another installer may already have applied this step and a
			// later audited addition to the same table.
			if current, inspectErr := db.inspect(ctx, plan); inspectErr == nil && current.audit.Version >= step.Version {
				state = current
				continue
			}
			return state.audit, err
		}
		state, err = db.inspect(ctx, plan)
		if err != nil {
			return state.audit, err
		}
		if state.audit.Version < step.Version {
			if step.Version == catalogRunIndexVersion {
				if err := db.populateRunIndex(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not backfill existing runs: %w", step.Version, err)
				}
			}
			if step.Version == catalogWorkerClaimVersion {
				if err := db.populateWorkerClaimIndex(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not backfill held tickets: %w", step.Version, err)
				}
			}
			if step.Version == catalogIssueExecutionVersion {
				if err := db.populateIssueExecutionHistory(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify Issue history: %w", step.Version, err)
				}
			}
			if step.Version == catalogIssueDispatchVersion {
				if err := db.populateIssueDispatchLanes(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify Issue dispatch lanes: %w", step.Version, err)
				}
			}
			if isBusinessReportProjectCatalogRelease(step.Migration) {
				if err := db.populateBusinessReportProjects(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify its project catalog: %w", step.Version, err)
				}
			}
			if isBusinessReportIssueCatalogRelease(step.Migration) {
				if err := db.populateBusinessReportIssues(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify its Issue catalog: %w", step.Version, err)
				}
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
			}
			if isInsightSourceHistoryCatalogRelease(step.Migration) {
				if err := db.initializeInsightSourceHistory(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not initialize Insight source history: %w", step.Version, err)
				}
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
			}
			if isInsightProjectHistoryCatalogRelease(step.Migration) {
				if err := db.populateInsightProjectHistory(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify project Insight sources: %w", step.Version, err)
				}
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
			}
			if isInsightManagementCatalogRelease(step.Migration) || isNativeMRObservationsCatalogRelease(step.Migration) {
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
			}
			if isNativeMRDiscoveryCatalogRelease(step.Migration) {
				if err := db.populateNativeMRDiscovery(ctx); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify native MR discovery: %w", step.Version, err)
				}
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
			}
			if isBusinessReportRunCatalogRelease(step.Migration) {
				if err := db.populateBusinessReportRuns(ctx, step.Version-1); err != nil {
					return state.audit, fmt.Errorf("ScyllaDB execution migration %d could not verify its Run catalog: %w", step.Version, err)
				}
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
				if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err != nil {
					return state.audit, errors.Join(errBusinessReportRunCatalog, err)
				}
			}
			if isNativeMRTrackerCatalogRelease(step.Migration) {
				if err := db.requireExecutionOffline(ctx, exclusiveUpgrade); err != nil {
					return state.audit, err
				}
				if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err != nil {
					return state.audit, errors.Join(errNativeMRTrackerUnavailable, err)
				}
			}
			if err := db.seal(ctx, row); err != nil {
				return state.audit, err
			}
		}
		state, err = db.inspect(ctx, plan)
		if err != nil {
			return state.audit, err
		}
		if state.audit.Version < step.Version {
			return state.audit, fmt.Errorf("ScyllaDB execution migration %d did not become auditable", step.Version)
		}
	}
	return state.audit, nil
}

func (db catalogDB) ensureMigrationSchema(ctx context.Context, plan []catalogMigration, step catalogMigration) error {
	for i, table := range step.tables {
		if err := db.ensureTable(ctx, table, step.statements[i]); err != nil {
			return err
		}
	}
	for _, addition := range step.additions {
		if err := db.ensureColumnAddition(ctx, plan, step.Version, addition); err != nil {
			return err
		}
	}
	return nil
}

func catalogConfiguration(ctx context.Context, session *gocql.Session, keyspace string) (catalogDB, []catalogMigration, executionstorage.Audit, error) {
	plan, err := readCatalogPlan()
	audit := newCatalogAudit(plan)
	db := catalogDB{session: session, keyspace: keyspace}
	if err != nil {
		return db, nil, audit, err
	}
	if err := validateKeyspace(keyspace); err != nil {
		return db, plan, audit, err
	}
	if session == nil {
		return db, plan, audit, errors.New("ScyllaDB execution catalog requires a connected session")
	}
	if err := db.checkKeyspace(ctx); err != nil {
		return db, plan, audit, err
	}
	hasHistory, err := db.checkTable(ctx, plan[0].tables[0])
	if err != nil || !hasHistory {
		return db, plan, audit, err
	}
	filename, err := db.optionalReleaseFilename(ctx, catalogMySQLIssueDispatchVersion)
	if err != nil {
		return db, plan, audit, err
	}
	if filename == mysqlIssueDispatchCatalogFile {
		plan, err = readMySQLIssueDispatchCatalogPlan(plan)
		if err != nil {
			return db, plan, audit, err
		}
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err != nil {
			return db, plan, newCatalogAudit(plan), err
		}
	}
	if filename == businessDomainCatalogFilename(len(plan)+1) {
		plan, err = extendBusinessDomainCatalogPlan(plan)
		if err != nil {
			return db, plan, newCatalogAudit(plan), err
		}
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err != nil {
			return db, plan, newCatalogAudit(plan), err
		}
		if filename == businessDomainAssignmentCatalogFilename(len(plan)+1) {
			plan, err = extendBusinessDomainAssignmentCatalogPlan(plan)
			if err != nil {
				return db, plan, newCatalogAudit(plan), err
			}
			filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
			if err != nil {
				return db, plan, newCatalogAudit(plan), err
			}
			if filename == businessReportProjectCatalogFilename(len(plan)+1) {
				plan, err = extendBusinessReportProjectCatalogPlan(plan)
				if err != nil {
					return db, plan, newCatalogAudit(plan), err
				}
				filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
				if err != nil {
					return db, plan, newCatalogAudit(plan), err
				}
				if filename == businessReportIssueCatalogFilename(len(plan)+1) {
					plan, err = extendBusinessReportIssueCatalogPlan(plan)
					if err != nil {
						return db, plan, newCatalogAudit(plan), err
					}
					filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
					if err != nil {
						return db, plan, newCatalogAudit(plan), err
					}
					if filename == insightSourcesCatalogFilename(len(plan)+1) {
						plan, err = extendInsightSourcesCatalogPlan(plan)
						if err != nil {
							return db, plan, newCatalogAudit(plan), err
						}
						filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
						if err != nil {
							return db, plan, newCatalogAudit(plan), err
						}
						if filename == insightExecutionWriteCatalogFilename(len(plan)+1) {
							plan, err = extendInsightExecutionWriteCatalogPlan(plan)
							if err != nil {
								return db, plan, newCatalogAudit(plan), err
							}
							filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
							if err != nil {
								return db, plan, newCatalogAudit(plan), err
							}
							if filename == insightSourceHistoryCatalogFilename(len(plan)+1) {
								plan, err = extendInsightSourceHistoryCatalogPlan(plan)
								if err != nil {
									return db, plan, newCatalogAudit(plan), err
								}
								filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
								if err != nil {
									return db, plan, newCatalogAudit(plan), err
								}
								if filename == insightProjectHistoryCatalogFilename(len(plan)+1) {
									plan, err = extendInsightProjectHistoryCatalogPlan(plan)
									if err != nil {
										return db, plan, newCatalogAudit(plan), err
									}
									filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
									if err != nil {
										return db, plan, newCatalogAudit(plan), err
									}
									if filename == insightManagementCatalogFilename(len(plan)+1) {
										plan, err = extendInsightManagementCatalogPlan(plan)
										if err != nil {
											return db, plan, newCatalogAudit(plan), err
										}
										filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
										if err != nil {
											return db, plan, newCatalogAudit(plan), err
										}
										if filename == nativeMRObservationsCatalogFilename(len(plan)+1) {
											plan, err = extendNativeMRObservationsCatalogPlan(plan)
											if err != nil {
												return db, plan, newCatalogAudit(plan), err
											}
											filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
											if err != nil {
												return db, plan, newCatalogAudit(plan), err
											}
											if filename == nativeMRDiscoveryCatalogFilename(len(plan)+1) {
												plan, err = extendNativeMRDiscoveryCatalogPlan(plan)
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	if err == nil && isNativeMRDiscoveryCatalogRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == businessReportRunCatalogFilename(len(plan)+1) {
			plan, err = extendBusinessReportRunCatalogPlan(plan)
		}
	}
	if err == nil && isBusinessReportRunCatalogRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == nativeMRTrackerCatalogFilename(len(plan)+1) {
			plan, err = extendNativeMRTrackerCatalogPlan(plan)
		}
	}
	if err == nil && isNativeMRTrackerCatalogRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == workflowReferenceCatalogFilename(len(plan)+1) {
			plan, err = extendWorkflowReferenceCatalogPlan(plan)
		}
	}
	if err == nil && isWorkflowReferenceCatalogRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == runFamilyCatalogFilename(len(plan)+1) {
			plan, err = extendRunFamilyCatalogPlan(plan)
		}
	}
	if err == nil && isRunFamilyCatalogRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == runFamilyChildrenFilename(len(plan)+1) {
			plan, err = extendRunFamilyChildrenPlan(plan)
		}
	}
	if err == nil && isRunFamilyChildrenRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == runFamilyHandoffFilename(len(plan)+1) {
			plan, err = extendRunFamilyHandoffPlan(plan)
		}
	}
	if err == nil && isRunFamilyHandoffRelease(plan[len(plan)-1].Migration) {
		filename, err = db.optionalReleaseFilename(ctx, len(plan)+1)
		if err == nil && filename == packedFixedAdmissionCatalogFilename(len(plan)+1) {
			plan, err = extendPackedFixedAdmissionCatalogPlan(plan)
		}
	}
	return db, plan, newCatalogAudit(plan), err
}

func (db catalogDB) inspect(ctx context.Context, plan []catalogMigration) (catalogInspection, error) {
	if err := db.agree(ctx); err != nil {
		return catalogInspection{audit: newCatalogAudit(plan)}, err
	}
	var state catalogInspection
	var err error
	for range 3 {
		state, err = db.inspectOnce(ctx, plan)
		if !errors.Is(err, errCatalogChanging) {
			return state, err
		}
	}
	return state, err
}

func (db catalogDB) inspectOnce(ctx context.Context, plan []catalogMigration) (catalogInspection, error) {
	state := catalogInspection{audit: newCatalogAudit(plan)}
	ledger := plan[0].tables[0]
	var err error
	state.hasHistory, err = db.checkTable(ctx, ledger)
	if err != nil {
		return state, err
	}
	var records []catalogRecord
	if state.hasHistory {
		records, err = db.records(ctx, len(plan)+1)
		if err != nil {
			return state, err
		}
		state.audit, err = inspectCatalogRecords(records, plan)
		if err != nil {
			return state, err
		}
	}
	tables, err := db.listTables(ctx)
	if err != nil {
		return state, err
	}
	if tables[ledger.name] != state.hasHistory {
		return state, errCatalogChanging
	}
	if err := db.rejectUnmanagedObjects(ctx); err != nil {
		return state, err
	}
	for _, step := range plan {
		for _, table := range step.tables {
			if table.name == ledger.name {
				delete(tables, table.name)
				continue
			}
			found := tables[table.name]
			if found && step.Version > len(records) {
				// Check the serial receipt once before declaring an external
				// DDL collision. A concurrent installer may just have published it.
				if state.hasHistory {
					if _, err := db.serialRecord(ctx, step.Version); err == nil {
						return state, errCatalogChanging
					}
				}
				return state, fmt.Errorf("ScyllaDB execution table %q has no prepared migration receipt", table.name)
			}
			if !found && step.Version <= state.audit.Version {
				return state, fmt.Errorf("ScyllaDB execution migration %d is missing table %q", step.Version, table.name)
			}
			if found {
				observed, present, err := db.readTable(ctx, table.name)
				if err != nil {
					return state, err
				}
				if !present {
					return state, errCatalogChanging
				}
				if err := db.checkCatalogTableShape(ctx, plan, state, observed, table); err != nil {
					return state, err
				}
				delete(tables, table.name)
			}
		}
	}
	if len(tables) != 0 {
		return state, errors.New("ScyllaDB execution keyspace contains tables outside its catalog; use a dedicated keyspace")
	}
	return state, nil
}

func (db catalogDB) checkCatalogTableShape(ctx context.Context, plan []catalogMigration, state catalogInspection, observed, initial catalogTable) error {
	applied := state.audit.Version
	prepared := len(state.audit.Attempts) != 0
	shapes := catalogTableShapes(initial, plan, applied, prepared)
	for _, shape := range shapes {
		if compareCatalogTable(observed, shape) == nil {
			return nil
		}
	}
	if state.hasHistory {
		// The ledger projection can predate another installer advancing one
		// or more steps. Reinspect only for an exact shape with its receipt.
		for _, step := range plan[applied:] {
			for _, shape := range catalogTableShapes(initial, plan, step.Version-1, true)[1:] {
				if compareCatalogTable(observed, shape) == nil {
					if row, err := db.serialRecord(ctx, step.Version); err == nil && row.filename == step.Filename && row.digest == step.SHA256 {
						return errCatalogChanging
					}
				}
			}
		}
	}
	return compareCatalogTable(observed, shapes[len(shapes)-1])
}

func (db catalogDB) ensureColumnAddition(ctx context.Context, plan []catalogMigration, version int, addition catalogColumnAddition) error {
	var initial catalogTable
	for _, step := range plan[:version] {
		for _, table := range step.tables {
			if table.name == addition.table {
				initial = table
			}
		}
	}
	shapes := catalogTableShapes(initial, plan, version-1, true)
	var ddlErr error
	for attempt := range 4 {
		observed, found, err := db.readTable(ctx, addition.table)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("ScyllaDB execution column addition is missing table %q", addition.table)
		}
		if !slices.ContainsFunc(shapes, func(shape catalogTable) bool { return compareCatalogTable(observed, shape) == nil }) {
			return compareCatalogTable(observed, shapes[len(shapes)-1])
		}
		if _, present := observed.columns[addition.name]; present {
			return nil
		}
		if attempt == 3 {
			break
		}
		ddlErr = db.executeSchema(ctx, addition.statement())
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if ddlErr != nil {
			// A concurrent ALTER may have committed while the response was
			// in flight. Refresh the physical schema before rechecking.
			if err := db.agree(ctx); err != nil {
				return err
			}
		}
	}
	if ddlErr != nil {
		return ddlErr
	}
	return fmt.Errorf("ScyllaDB execution column %q is missing after DDL", addition.name)
}

func (db catalogDB) ensureTable(ctx context.Context, expected catalogTable, statement string) error {
	var ddlErr error
	for attempt := range 3 {
		if present, err := db.checkTable(ctx, expected); present || err != nil {
			return err
		}
		ddlErr = db.executeSchema(ctx, statement)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if ddlErr == nil {
			break
		}
		if attempt < 2 {
			// Concurrent exact CREATE statements may advance schema while the
			// other caller is processing a conflicting DDL response.
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	if present, err := db.checkTable(ctx, expected); present || err != nil {
		return err
	}
	if ddlErr != nil {
		return ddlErr
	}
	return fmt.Errorf("ScyllaDB execution table %q is still missing after DDL", expected.name)
}
