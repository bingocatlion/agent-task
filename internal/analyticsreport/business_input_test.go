// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"testing"

	"agentflow/internal/domain"
)

func TestBusinessDeliveryInputGroups(t *testing.T) {
	in := BusinessDeliveryInput{
		Filter:   domain.AnalyticsFilter{ProjectIDs: []string{"one", "two", "other", "missing", "three"}},
		Projects: []domain.Project{{ID: "one", BusinessDomainID: "a"}, {ID: "two", BusinessDomainID: "b"}, {ID: "three", BusinessDomainID: "b"}, {ID: "other"}, {ID: "missing", BusinessDomainID: "gone"}, {ID: "hidden", BusinessDomainID: "empty"}},
		Domains:  []domain.BusinessDomain{{ID: "b", Name: "支付", Active: true}, {ID: "empty"}, {ID: "a", Name: "广告"}},
	}
	var out domain.BusinessDomainReport
	if err := in.PopulateDelivery(&out); err != nil {
		t.Fatal(err)
	}
	g := out.BusinessDomains
	if len(out.Projects) != 5 || len(g) != 3 || g[0].ID != "b" || g[0].Name != "支付" || !g[0].Active || g[0].ProjectCount != 2 || g[1].ID != "a" || g[1].Active || g[1].Name != "广告" || g[2].ID != "" || g[2].Name != "未分类" || !g[2].Active || g[2].ProjectCount != 1 {
		t.Fatalf("unexpected project grouping: %+v", out)
	}
	in.Domains = nil
	if err := in.PopulateDelivery(&out); err != nil || len(out.BusinessDomains) != 1 || out.BusinessDomains[0].ID != "" {
		t.Fatalf("unclassified grouping: %+v %v", out, err)
	}
	in.Filter.ProjectIDs = []string{}
	if err := in.PopulateDelivery(&out); err != nil || out.Projects == nil || out.BusinessDomains == nil || len(out.Projects)+len(out.BusinessDomains) != 0 {
		t.Fatalf("empty report: %+v %v", out, err)
	}
}
