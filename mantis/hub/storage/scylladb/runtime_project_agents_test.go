// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaProjectAgentsReadLegacyGrantsAndTrackCredentialEpoch(t *testing.T) {
	db, writer, key, secondary := runtimeFixture(t)
	reader := &TenantStore{db: db}
	ctx := t.Context()
	if _, err := runRuntimeMutation(ctx, writer, key.Tenant, func(tx *runtimeMutation) (bool, error) {
		project, err := projectRecord(ctx, tx.snapshot, key.Project)
		if err != nil {
			return false, err
		}
		project.Agents = nil
		return true, tx.put("project/"+key.Project, project)
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := reader.ListRuntimeAgents(ctx, key, testAgentBearer)
	if err != nil || len(rows) != 1 || rows[0].ID != "agent" || rows[0].State != "offline" {
		t.Fatalf("legacy grants did not resolve: %+v, %v", rows, err)
	}
	_, err = reader.ListRuntimeAgents(ctx, secondary, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	change := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, NewCredential: secondaryBearer, Lifetime: time.Hour, Channel: storage.CredentialChannelBoth}
	grant := storage.AgentProjectGrant{Enabled: true, Scope: "read"}
	if _, err := writer.PutRuntimeProjectGrant(ctx, change, grant, 0); err != nil {
		t.Fatal(err)
	}
	rows, err = reader.ListRuntimeAgents(ctx, secondary, testOwnerBearer)
	if err != nil || len(rows) != 1 || rows[0].State != "disabled" || !rows[0].Expires.IsZero() {
		t.Fatalf("home credential leaked into the secondary project: %+v, %v", rows, err)
	}
	if _, err := writer.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	rows, err = reader.ListRuntimeAgents(ctx, secondary, secondaryBearer)
	if err != nil || len(rows) != 1 || rows[0].Scope != "read" || rows[0].State != "offline" || rows[0].Expires.IsZero() {
		t.Fatalf("issued project credential did not enable presence: %+v, %v", rows, err)
	}
	grant.Enabled = false
	if _, err := writer.PutRuntimeProjectGrant(ctx, change, grant, 1); err != nil {
		t.Fatal(err)
	}
	rows, err = reader.ListRuntimeAgents(ctx, secondary, testOwnerBearer)
	if err != nil || len(rows) != 0 {
		t.Fatalf("revoked grant remains listed: %+v, %v", rows, err)
	}
}
