// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func TestMongoProjectBusinessDomainAssignmentAndHistory(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	domains, err := OpenBusinessDomainsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const projectID = "execution-domain-project"
	const first = "active-domain-first"
	const second = "active-domain-second"
	const inactive = "inactive-domain"
	const owner = int64(11)
	const administrator = int64(12)
	for _, fixture := range []domain.BusinessDomain{
		{ID: first, Name: "First domain", Active: true},
		{ID: second, Name: "Second domain", Active: true},
		{ID: inactive, Name: "Inactive domain"},
	} {
		if err := domains.PutBusinessDomain(fixture, nil); err != nil {
			t.Fatal(err)
		}
	}
	mustPutMongoProject(t, projects, domain.Project{
		ID: projectID, Name: "Scope", OwnerID: owner, Members: []domain.ProjectMember{{UserID: 22, Role: domain.ProjectRoleViewer}},
	})
	base, ok := projects.Project(projectID)
	if !ok {
		t.Fatal("missing project before business domain assignment")
	}
	mustMongoProjectError(t, projects.SetProjectBusinessDomain(projectID, "", first, 22, "wrong actor", true), apperr.Forbidden)
	mustMongoProjectError(t, projects.SetProjectBusinessDomain(projectID, "", inactive, owner, "disabled", true), apperr.Invalid)
	mustMongoProjectError(t, projects.SetProjectBusinessDomain(projectID, "", "missing-domain", owner, "missing", true), apperr.NotFound)
	if history, err := projects.ProjectBusinessDomainHistory(projectID); err != nil || len(history) != 0 {
		t.Fatalf("failed assignment recorded history: rows=%d error=%v", len(history), err)
	}
	if err := projects.SetProjectBusinessDomain(projectID, "", first, owner, "  first assignment  ", true); err != nil {
		t.Fatal(err)
	}
	assigned, ok := projects.Project(projectID)
	history, err := projects.ProjectBusinessDomainHistory(projectID)
	if !ok || assigned.BusinessDomainID != first || assigned.MembersVersion != base.MembersVersion || err != nil || len(history) != 1 {
		t.Fatalf("assignment did not persist atomically with history: rows=%d error=%v", len(history), err)
	}
	initial := history[0]
	if initial.ID <= 0 || initial.ProjectID != projectID || initial.FromDomainID != "" || initial.ToDomainID != first ||
		initial.ActorID != owner || initial.Reason != "first assignment" || initial.CreatedAt.IsZero() {
		t.Fatal("first assignment audit record is incomplete")
	}
	mustMongoProjectError(t, projects.SetProjectBusinessDomain(projectID, "", second, administrator, "stale update", false), apperr.Conflict)
	mustMongoProjectError(t, projects.SetProjectBusinessDomain(projectID, first, second, owner, "owner-only reassignment", true), apperr.Forbidden)
	if err := projects.SetProjectBusinessDomain(projectID, first, first, administrator, "no change", false); err != nil {
		t.Fatal(err)
	}
	base.Name = "Edited with older domain snapshot"
	mustPutMongoProject(t, projects, base)
	if current, ok := projects.Project(projectID); !ok || current.BusinessDomainID != first || current.Name != base.Name {
		t.Fatal("general project settings overwrote business domain ownership")
	}
	if err := projects.SetProjectBusinessDomain(projectID, first, second, administrator, "handoff", false); err != nil {
		t.Fatal(err)
	}
	current, ok := projects.Project(projectID)
	history, err = projects.ProjectBusinessDomainHistory(projectID)
	if !ok || current.BusinessDomainID != second || current.MembersVersion != base.MembersVersion || err != nil || len(history) != 2 {
		t.Fatalf("business domain handoff lost the audit trail or changed project access: rows=%d error=%v", len(history), err)
	}
	if latest := history[0]; latest.ID <= initial.ID || latest.FromDomainID != first || latest.ToDomainID != second ||
		latest.Reason != "handoff" || latest.ActorID != administrator || history[1] != initial {
		t.Fatal("domain assignment history did not record the single successful handoff in order")
	}
}
