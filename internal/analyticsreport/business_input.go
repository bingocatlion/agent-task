// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import "agentflow/internal/domain"

// BusinessDeliveryInput binds the selected catalog to a single evidence window.
// Reusing the evidence with a different window would omit candidate MR artifacts.
type BusinessDeliveryInput struct {
	Filter   domain.AnalyticsFilter
	Projects []domain.Project
	Domains  []domain.BusinessDomain
	Evidence DeliveryEvidence
}

// PopulateDelivery initializes the current project attribution and fills only
// the delivery metrics. The caller supplies usage, pricing and reconciliation
// separately before publishing a complete BusinessDomainReport.
func (in BusinessDeliveryInput) PopulateDelivery(out *domain.BusinessDomainReport) error {
	out.Attribution, out.From, out.To = "current", in.Filter.From, in.Filter.To
	out.Projects = []domain.BusinessDomainProjectUsage{}
	out.BusinessDomains = []domain.BusinessDomainUsage{}
	counts := map[string]int{}
	for _, p := range in.Projects {
		if !in.Filter.MatchesProject(p.ID) {
			continue
		}
		out.Projects = append(out.Projects, domain.BusinessDomainProjectUsage{AnalyticsProjectUsage: domain.AnalyticsProjectUsage{ProjectID: p.ID}, Name: p.Name, BusinessDomainID: p.BusinessDomainID})
		counts[p.BusinessDomainID]++
	}
	for _, d := range in.Domains {
		if counts[d.ID] > 0 {
			out.BusinessDomains = append(out.BusinessDomains, domain.BusinessDomainUsage{ID: d.ID, Name: d.Name, Active: d.Active, ProjectCount: counts[d.ID]})
		}
	}
	if counts[""] > 0 {
		out.BusinessDomains = append(out.BusinessDomains, domain.BusinessDomainUsage{Name: "未分类", Active: true, ProjectCount: counts[""]})
	}
	return PopulateBusinessDeliveryMetrics(out, in.Filter, in.Evidence)
}
