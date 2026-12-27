// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// ErrCutoverRunFamilyPlanPredecessor is safe to report after runtime admission
// has verified the requested cutover lineage.
var ErrCutoverRunFamilyPlanPredecessor = errors.New("ScyllaDB run family catalog planning requires the verified cutover report release")

// PlanCutoverBusinessReportCatalog reports the exact pending business report
// releases inside a verified cutover admission callback. It performs no CQL writes
// and does not grant installation or runtime authority for the resulting plan.
func PlanCutoverBusinessReportCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	baseline, ok := cutoverRuntimeAudit(ctx, session, keyspace)
	if !ok {
		return executionstorage.Audit{}, errors.New("ScyllaDB report catalog planning requires verified v29 runtime admission")
	}
	plan, err := readCutoverBusinessReportCatalogPlan()
	if err != nil {
		return executionstorage.Audit{}, err
	}
	audit := newCatalogAudit(plan)
	audit.Version = baseline.Version
	audit.History = baseline.History
	audit.Pending = audit.Pending[baseline.Version:]
	return audit, nil
}

func readCutoverBusinessReportCatalogPlan() ([]catalogMigration, error) {
	plan, err := readCutoverInsightPlan()
	if err != nil {
		return nil, err
	}
	for _, extend := range []func([]catalogMigration) ([]catalogMigration, error){
		extendNativeMRObservationsCatalogPlan,
		extendNativeMRDiscoveryCatalogPlan,
		extendBusinessReportRunCatalogPlan,
		extendNativeMRTrackerCatalogPlan,
	} {
		plan, err = extend(plan)
		if err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func readCutoverRunFamilyPlan() ([]catalogMigration, error) {
	plan, err := readCutoverBusinessReportCatalogPlan()
	if err != nil {
		return nil, err
	}
	for _, extend := range []func([]catalogMigration) ([]catalogMigration, error){
		extendWorkflowReferenceCatalogPlan,
		extendRunFamilyCatalogPlan,
		extendRunFamilyChildrenPlan,
		extendRunFamilyHandoffPlan,
	} {
		plan, err = extend(plan)
		if err != nil {
			return nil, err
		}
	}
	return plan, nil
}

// PlanCutoverRunFamilyCatalog previews the nested execution releases that can
// follow the exact verified MySQL cutover report catalog.
func PlanCutoverRunFamilyCatalog(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, error) {
	baseline, ok := cutoverRuntimeAudit(ctx, session, keyspace)
	if !ok || baseline.Version != scyllaCutoverNativeReportVersion || baseline.TargetVersion != baseline.Version ||
		len(baseline.History) != baseline.Version || len(baseline.Pending) != 0 || len(baseline.Attempts) != 0 {
		return executionstorage.Audit{}, ErrCutoverRunFamilyPlanPredecessor
	}
	plan, err := readCutoverRunFamilyPlan()
	if err != nil {
		return executionstorage.Audit{}, err
	}
	if len(plan) != scyllaCutoverRunFamilyVersion {
		return executionstorage.Audit{}, errors.New("ScyllaDB run family catalog predecessor differs from the cutover report plan")
	}
	for i, step := range plan[:baseline.Version] {
		applied := baseline.History[i]
		if applied.Version != step.Version || applied.Filename != step.Filename || applied.SHA256 != step.SHA256 {
			return executionstorage.Audit{}, errors.New("ScyllaDB run family catalog predecessor differs from the cutover report plan")
		}
	}
	audit := newCatalogAudit(plan)
	audit.Version = baseline.Version
	audit.History = baseline.History
	audit.Pending = audit.Pending[baseline.Version:]
	return audit, nil
}
