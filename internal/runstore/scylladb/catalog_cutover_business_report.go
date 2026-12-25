// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// PlanCutoverBusinessReportCatalog reports the exact pending business report
// releases inside a verified v29 admission callback. It performs no CQL writes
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
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return nil, err
	}
	for _, extend := range []func([]catalogMigration) ([]catalogMigration, error){
		appendBusinessDomainCatalogRelease,
		extendBusinessDomainAssignmentCatalogPlan,
		extendBusinessReportProjectCatalogPlan,
		extendBusinessReportIssueCatalogPlan,
		extendInsightSourcesCatalogPlan,
		extendInsightExecutionWriteCatalogPlan,
		extendInsightSourceHistoryCatalogPlan,
		extendInsightProjectHistoryCatalogPlan,
		extendInsightManagementCatalogPlan,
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
