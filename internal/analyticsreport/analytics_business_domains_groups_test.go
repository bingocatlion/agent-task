package analyticsreport

import (
	"reflect"
	"testing"

	"agentflow/internal/domain"
)

func TestAddBusinessDomainProjectUsageSumsAndAndsCostKnown(t *testing.T) {
	g := &domain.BusinessDomainUsage{ID: "bd", ProjectCount: 3, CostKnown: true}
	addBusinessDomainProjectUsage(g, domain.AnalyticsProjectUsage{ProjectID: "p1", Runs: 3, Success: 2, Failed: 1, Tokens: 100, CostUSD: 1.5, CostCNY: 10, UniqueIssues: 2, CostKnown: true})
	addBusinessDomainProjectUsage(g, domain.AnalyticsProjectUsage{ProjectID: "p2", Runs: 1, Success: 1, Tokens: 50, CostUSD: 0.5, CostCNY: 4, UniqueIssues: 1, CostKnown: false})
	addBusinessDomainProjectUsage(g, domain.AnalyticsProjectUsage{ProjectID: "p3", CostKnown: true})
	want := domain.BusinessDomainUsage{ID: "bd", ProjectCount: 3, Runs: 4, Success: 3, Failed: 1, Tokens: 150, CostUSD: 2, CostCNY: 14, UniqueIssues: 3, CostKnown: false}
	if !reflect.DeepEqual(*g, want) {
		t.Fatalf("usage = %+v, want %+v", *g, want)
	}
}
