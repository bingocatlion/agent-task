// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"reflect"
	"testing"

	"github.com/gocql/gocql"
)

func TestCutoverBusinessReportCatalogPlanPreservesAuthorizedPrefix(t *testing.T) {
	cutover, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := readCutoverBusinessReportCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	if len(plan) != 42 || !reflect.DeepEqual(cutover, plan[:29]) {
		t.Fatal("business report plan must retain the exact v29 cutover prefix")
	}
	if _, err := extendBusinessDomainCatalogPlan(cutover); err == nil {
		t.Fatal("ordinary business domain upgrade accepted the cutover lineage")
	}
	known := make(map[string]catalogTable)
	for _, step := range plan {
		if step.Version > len(cutover) && !validMySQLHistorySHA256(step.SHA256) {
			t.Fatalf("invalid digest for %s", step.Filename)
		}
		for _, table := range step.tables {
			if _, exists := known[table.name]; exists {
				t.Fatalf("%s redeclares %s", step.Filename, table.name)
			}
			known[table.name] = table
		}
		for _, addition := range step.additions {
			table, exists := known[addition.table]
			if _, duplicate := table.columns[addition.name]; !exists || duplicate {
				t.Fatalf("%s has an invalid addition to %s.%s", step.Filename, addition.table, addition.name)
			}
			known[addition.table] = addition.apply(table)
		}
	}
	if plan[29].Filename != "030_execution_business_domains.cql" || plan[41].Filename != "042_execution_native_mr_tracker.cql" {
		t.Fatal("business report releases are outside the expected v29 branch")
	}
	baseline := newCatalogAudit(cutover)
	baseline.Version, baseline.History, baseline.Pending = 29, baseline.Pending, nil
	baseline.History[28].BatchID = "authorized-batch"
	session := &gocql.Session{}
	const keyspace = "execution"
	var retained context.Context
	_, err = withCutoverRuntimeAudit(t.Context(), session, keyspace, baseline, func(ctx context.Context, runtime *gocql.Session) (func(), error) {
		retained = context.WithoutCancel(ctx)
		audit, err := PlanCutoverBusinessReportCatalog(ctx, runtime, keyspace)
		if err != nil || audit.Version != 29 || audit.TargetVersion != 42 || !reflect.DeepEqual(audit.History, baseline.History) ||
			!reflect.DeepEqual(audit.Pending, newCatalogAudit(plan).Pending[29:]) {
			t.Fatalf("catalog plan differs from its authorized and pending releases: %v", err)
		}
		if _, err := PlanCutoverBusinessReportCatalog(ctx, runtime, "other"); err == nil {
			t.Fatal("catalog plan accepted another keyspace")
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PlanCutoverBusinessReportCatalog(retained, session, keyspace); err == nil {
		t.Fatal("catalog plan escaped the lifetime of the verified admission")
	}
}
