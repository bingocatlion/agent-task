// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gin-gonic/gin"
)

type businessReportProbe struct {
	projectstore.BusinessDomainCatalog
	filters        []domain.AnalyticsFilter
	projectIDs     [][]string
	domainIDs      [][]string
	projectReadErr error
}

func (*businessReportProbe) BusinessDomains() ([]domain.BusinessDomain, error) {
	return []domain.BusinessDomain{
		{ID: "managed", ManagerIDs: []int64{7}},
		{ID: "shared", ViewerIDs: []int64{7}},
		{ID: "private"},
	}, nil
}

func (p *businessReportProbe) BusinessReportProjects(context.Context) ([]domain.Project, error) {
	if p.projectReadErr != nil {
		return nil, p.projectReadErr
	}
	return []domain.Project{
		{ID: "a", BusinessDomainID: "managed"},
		{ID: "b", BusinessDomainID: "shared"},
		{ID: "c", BusinessDomainID: "private", OwnerID: 7},
		{ID: "mine", OwnerID: 7},
		{ID: "other", OwnerID: 8},
	}, nil
}

func (p *businessReportProbe) BusinessDomainReport(filter domain.AnalyticsFilter, projects []domain.Project, domains []domain.BusinessDomain) (domain.BusinessDomainReport, error) {
	p.filters = append(p.filters, filter)
	var projectIDs, domainIDs []string
	for _, project := range projects {
		projectIDs = append(projectIDs, project.ID)
	}
	for _, d := range domains {
		domainIDs = append(domainIDs, d.ID)
	}
	p.projectIDs, p.domainIDs = append(p.projectIDs, projectIDs), append(p.domainIDs, domainIDs)
	return domain.BusinessDomainReport{Grain: filter.Grain}, nil
}

func TestBusinessReportInjectedScope(t *testing.T) {
	probe := &businessReportProbe{}
	h := &businessDomainsHandlers{deps: &deps{fixedExecution: true}, catalog: probe, reportProjects: probe}
	request := func(router http.Handler, userID int64, scope string, status int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/business-domain-report?businessDomainId="+scope, nil)
		req = req.WithContext(context.WithValue(req.Context(), requestUserContextKey{}, &auth.User{ID: userID, LoginName: "report-reader"}))
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, req)
		if resp.Code != status {
			t.Fatalf("user %d scope %q got %d, want %d", userID, scope, resp.Code, status)
		}
	}
	withoutReader := gin.New()
	registerBusinessDomainRoutes(withoutReader, h, &projectsHandlers{})
	request(withoutReader, 7, "all", http.StatusNotFound)

	h.reportReader = probe
	router := gin.New()
	registerBusinessDomainRoutes(router, h, &projectsHandlers{})
	request(router, 7, "private", http.StatusForbidden)
	request(router, 7, "all", http.StatusOK)
	probe.projectReadErr = errors.New("cannot read the project scope")
	request(router, 7, "all", http.StatusServiceUnavailable)
	probe.projectReadErr = nil
	request(router, 7, "all", http.StatusOK)
	request(router, 7, "unclassified", http.StatusOK)
	request(router, 9, "all", http.StatusOK)

	want := [][]string{{"a", "b", "mine"}, {"mine"}, {}}
	if len(probe.filters) != len(want) {
		t.Fatalf("unexpected report calls: %+v", probe.filters)
	}
	wantDomains := [][]string{{"managed", "shared"}, {"managed", "shared"}, {}}
	for i, f := range probe.filters {
		if f.ProjectIDs == nil || !slices.Equal(f.ProjectIDs, want[i]) ||
			!slices.Equal(probe.projectIDs[i], want[i]) || !slices.Equal(probe.domainIDs[i], wantDomains[i]) {
			t.Fatalf("call %d scope %#v, input projects %#v, input domains %#v", i, f.ProjectIDs, probe.projectIDs[i], probe.domainIDs[i])
		}
	}
}
