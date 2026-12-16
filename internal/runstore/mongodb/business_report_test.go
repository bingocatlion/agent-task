// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoBusinessReportActorSnapshot(t *testing.T) {
	var mu sync.Mutex
	observe := false
	reads := map[string]string{}
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		mu.Lock()
		defer mu.Unlock()
		if observe && cmd.CommandName == "find" {
			name := cmd.Command.Lookup("find").StringValue()
			if cmd.Command.Lookup("autocommit").Type == 0 {
				t.Errorf("read outside report snapshot: %s", name)
			}
			reads[name] = cmd.Command.Lookup("lsid").String() + cmd.Command.Lookup("txnNumber").String()
		}
	}})
	stores, _, err := OpenExecutionStores(ctx, runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	account := func(name string) domain.User {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: name})
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	user, owner, admin := account("report-viewer"), account("report-owner"), account("report-admin")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, d := range []domain.BusinessDomain{
		{ID: "visible", Name: "Visible", Active: true, ViewerIDs: []int64{user.ID}},
		{ID: "hidden", Name: "Hidden", Active: true, ManagerIDs: []int64{owner.ID}},
		{ID: "empty", Name: "Empty", Active: true, ManagerIDs: []int64{user.ID}},
	} {
		if err := stores.BusinessDomains.PutBusinessDomain(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []struct {
		id, businessDomain string
		owner              int64
	}{
		{"a-visible", "visible", owner.ID}, {"b-hidden", "hidden", user.ID},
		{"c-owned", "", user.ID}, {"d-private", "", owner.ID}, {"e-archived", "visible", owner.ID},
	} {
		if err := stores.Projects.PutProject(domain.Project{ID: p.id, Name: p.id, OwnerID: p.owner}); err != nil {
			t.Fatal(err)
		}
		if p.businessDomain != "" {
			if err := stores.Projects.SetProjectBusinessDomain(p.id, "", p.businessDomain, p.owner, "initial", true); err != nil {
				t.Fatal(err)
			}
		}
		run := fixtureRun(p.id, "run-"+p.id)
		run.Usage.TotalTokens = 10
		if err := runs.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	if err := stores.Projects.SetProjectArchived("e-archived", &now, owner.ID); err != nil {
		t.Fatal(err)
	}
	viewer := projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName}
	operator := projectstore.BusinessReportActor{UserID: admin.ID, LoginName: admin.LoginName}
	filter := domain.AnalyticsFilter{Grain: "day", TimeZone: "UTC"}
	read := func(selection string, actor projectstore.BusinessReportActor, ids ...string) domain.BusinessDomainReport {
		t.Helper()
		in, err := stores.Deliveries.BusinessReportInput(ctx, selection, filter, actor)
		if err != nil || !slices.Equal(in.Filter.ProjectIDs, ids) || in.Filter.ProjectIDs == nil || in.External == nil {
			t.Fatalf("%q scope %v, want %v: %v", selection, in.Filter.ProjectIDs, ids, err)
		}
		var report domain.BusinessDomainReport
		if err := in.PopulateDelivery(&report); err != nil {
			t.Fatal(err)
		}
		if report.Summary.TotalTokens != int64(10*len(ids)) || len(report.Projects) != len(ids) {
			t.Fatalf("%q report outside selected projects: %+v", selection, report)
		}
		return report
	}
	mu.Lock()
	observe = true
	mu.Unlock()
	read("", viewer, "a-visible", "c-owned")
	mu.Lock()
	observe = false
	for _, collection := range []string{accountEntries, businessDomainEntries, projectEntries, issueEntries, runSnapshots, insightExecutions} {
		if reads[collection] == "" || reads[collection] != reads[accountEntries] {
			t.Errorf("%s was not read in the actor snapshot: %v", collection, reads)
		}
	}
	mu.Unlock()
	read("unclassified", viewer, "c-owned")
	read("visible", viewer, "a-visible")
	read("empty", viewer)
	read("all", operator, "a-visible", "b-hidden", "c-owned", "d-private")
	read("unclassified", operator, "c-owned", "d-private")
	deny := func(selection string, actor projectstore.BusinessReportActor, kind apperr.Kind) {
		t.Helper()
		in, err := stores.Deliveries.BusinessReportInput(ctx, selection, filter, actor)
		mustMongoProjectError(t, err, kind)
		if in.Filter.ProjectIDs != nil || in.Projects != nil || in.External != nil {
			t.Fatalf("%q returned partial scope after denial: %+v", selection, in)
		}
	}
	deny("hidden", viewer, apperr.Forbidden)
	deny("absent", viewer, apperr.NotFound)
	deny("all", projectstore.BusinessReportActor{UserID: user.ID, LoginName: owner.LoginName, AllowlistedAdmin: true}, apperr.Forbidden)
	visible, err := stores.BusinessDomains.BusinessDomain("visible")
	if err != nil {
		t.Fatal(err)
	}
	visible.ViewerIDs = nil
	if err := stores.BusinessDomains.PutBusinessDomain(visible, &visible.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	deny("visible", viewer, apperr.Forbidden)
	read("all", viewer, "c-owned")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, ""); err != nil {
		t.Fatal(err)
	}
	read("all", operator)
	deny("hidden", operator, apperr.Forbidden)
	filter.ProjectIDs = []string{"b-hidden"}
	deny("all", viewer, apperr.Invalid)
}
