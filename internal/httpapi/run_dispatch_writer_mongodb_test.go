// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedDispatchWriterReadsCurrentMembershipFirst(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	const projectsCollection, accountsCollection = "execution_projects", "execution_accounts"
	var armed atomic.Bool
	var reads []string
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")).
		SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
			if !armed.Load() || cmd.CommandName != "find" || cmd.DatabaseName != db.Name() {
				return
			}
			collection, _ := cmd.Command.Lookup("find").StringValueOK()
			if collection == projectsCollection || collection == accountsCollection {
				concern, _ := cmd.Command.Lookup("readConcern").DocumentOK()
				level, _ := concern.Lookup("level").StringValueOK()
				if level != "majority" {
					t.Errorf("authorization read concern = %q", level)
				}
				reads = append(reads, collection)
			}
		}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Disconnect(context.Background()); err != nil {
			t.Error(err)
		}
	})
	accounts, err := executionmongo.OpenAccountsRepo(ctx, client.Database(db.Name()))
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, client.Database(db.Name()))
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "dispatch-writer-owner"})
	if err != nil {
		t.Fatal(err)
	}
	member, err := accounts.RefreshIdentity(domain.User{LoginName: "dispatch-writer-member"})
	if err != nil {
		t.Fatal(err)
	}
	const projectID, otherID = "dispatch-writer", "dispatch-writer-other"
	if err := projects.PutProject(domain.Project{ID: projectID, Name: projectID, OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: member.ID, Role: domain.ProjectRoleMember}}}); err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: otherID, Name: otherID, OwnerID: member.ID}); err != nil {
		t.Fatal(err)
	}
	d := deps{fixedExecution: true, projectAccess: projects, accountStore: accounts}
	check := func(user *auth.User, workflowProject string, pinned bool, want int, wantReads ...string) {
		t.Helper()
		reads = nil
		result := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(result)
		request := httptest.NewRequest(http.MethodPost, "/api/runs/dispatch", nil)
		c.Request = request.WithContext(context.WithValue(request.Context(), requestUserContextKey{}, user))
		armed.Store(true)
		if d.requireRunDispatchWriter(c, projectID, workflowProject, pinned) {
			c.Status(http.StatusOK)
		}
		armed.Store(false)
		if result.Code != want || !slices.Equal(reads, wantReads) {
			t.Fatalf("writer gate status=%d reads=%v, want status=%d reads=%v", result.Code, reads, want, wantReads)
		}
	}
	session := domainUserToAuth(member)
	check(session, projectID, true, http.StatusOK, projectsCollection)
	check(domainUserToAuth(owner), "", true, http.StatusOK, projectsCollection)
	check(session, otherID, true, http.StatusOK, accountsCollection, projectsCollection, projectsCollection)
	check(session, projectID, false, http.StatusOK, accountsCollection, projectsCollection)

	roster, found := projects.Project(projectID)
	if !found || len(roster.Members) != 1 {
		t.Fatal("fixture project roster is incomplete")
	}
	roster.Members[0].Role = domain.ProjectRoleViewer
	if err := projects.PutProject(roster); err != nil {
		t.Fatal(err)
	}
	check(session, projectID, true, http.StatusForbidden, projectsCollection, accountsCollection)
	if err := accounts.SetUserPlatformRole(member.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	check(session, projectID, true, http.StatusOK, projectsCollection, accountsCollection)
	session.IsPlatformAdmin = true
	check(session, projectID, true, http.StatusOK, accountsCollection)
	if err := accounts.SetUserPlatformRole(member.ID, ""); err != nil {
		t.Fatal(err)
	}
	check(session, projectID, true, http.StatusForbidden, accountsCollection, projectsCollection)
}
