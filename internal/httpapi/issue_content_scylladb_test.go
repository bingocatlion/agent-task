// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"image"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

type scyllaIssueListProbe struct {
	*scylladb.IssuesRepo
	requested [][]string
	global    int
}

func (r *scyllaIssueListProbe) Issues() []domain.Issue {
	r.global++
	return r.IssuesRepo.Issues()
}

func (r *scyllaIssueListProbe) ListIssuesForProjects(ctx context.Context, projects []string) ([]domain.Issue, error) {
	r.requested = append(r.requested, slices.Clone(projects))
	return r.IssuesRepo.ListIssuesForProjects(ctx, projects)
}

func TestScyllaExecutionIssueContentHTTPScopesListAndMoves(t *testing.T) {
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	writerAccounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	writerTokens, err := scylladb.OpenTokensRepo(ctx, writer, keyspace, writerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	writerProjects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerAccounts, err := scylladb.OpenAccountsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerTokens, err := scylladb.OpenTokensRepo(ctx, reader, keyspace, readerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	readerProjects, err := scylladb.OpenProjectsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := scylladb.OpenIssuesRepo(ctx, reader, keyspace, readerProjects, readerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, reader, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	store := &scyllaIssueListProbe{IssuesRepo: issues}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	fixtureAccount := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "scylla-issue-http-" + label
		user, err := writerAccounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("create the %s fixture account: %v", label, err)
		}
		token, err := newAPIToken()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256([]byte(token))
		if err := writerTokens.PutAPIToken(domain.APIToken{ID: login, Name: login, UserID: user.ID,
			TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return user.ID, map[string]string{"Authorization": "Bearer " + token}
	}
	owner, ownerToken := fixtureAccount("owner")
	member, memberToken := fixtureAccount("member-a")
	viewer, viewerToken := fixtureAccount("viewer-a")
	other, otherToken := fixtureAccount("member-b")
	const projectA, projectB = "http-scylla-issue-a", "http-scylla-issue-b"
	for _, project := range []domain.Project{
		{ID: projectA, Name: "Issue project A", OwnerID: owner, Members: []domain.ProjectMember{
			{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer},
		}},
		{ID: projectB, Name: "Issue project B", OwnerID: owner, Members: []domain.ProjectMember{{UserID: other, Role: domain.ProjectRoleMember}}},
	} {
		if err := writerProjects.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	dependencies := &deps{fixedExecution: true, issueStore: store, projectAccess: readerProjects, projectSettings: readerProjects,
		accountStore: readerAccounts, tokenStore: readerTokens, workflowReader: workflows}
	handler := issuesHandlers{deps: dependencies}
	router := gin.New()
	router.Use((&tokenHandlers{deps: dependencies}).userAccessAuth(), dependencies.assetWriteGuard())
	const collection = "/api/issues"
	router.GET(collection, handler.issues)
	router.POST(collection, handler.issues)
	router.PUT(collection, handler.issues)
	router.GET(collection+"/:id", handler.issue)
	router.GET(collection+"/:id/images/:imageId", handler.issue)
	router.POST(collection+"/:id/comments", handler.issue)
	check := func(method, path string, body any, auth map[string]string, expected int) *httptest.ResponseRecorder {
		t.Helper()
		result := requestWithHeaders(t, router, method, path, body, auth)
		if result.Code != expected {
			t.Fatalf("%s %s returned %d, expected %d: %s", method, path, result.Code, expected, result.Body.String())
		}
		return result
	}
	issueA := domain.Issue{Title: "first project issue", ProjectID: projectA, Description: "Scylla-backed content"}
	check(http.MethodPost, collection, issueA, viewerToken, http.StatusForbidden)
	check(http.MethodPost, collection, issueA, otherToken, http.StatusForbidden)
	var pngImage bytes.Buffer
	if err := png.Encode(&pngImage, image.NewNRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	var multipartBody bytes.Buffer
	form := multipart.NewWriter(&multipartBody)
	encoded, err := json.Marshal(issueA)
	if err != nil {
		t.Fatal(err)
	}
	if err := form.WriteField("issue", string(encoded)); err != nil {
		t.Fatal(err)
	}
	part, err := form.CreateFormFile("images", "scylla-issue.png")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(pngImage.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	create := httptest.NewRequest(http.MethodPost, collection, &multipartBody)
	create.Header.Set("Content-Type", form.FormDataContentType())
	create.Header.Set("Authorization", memberToken["Authorization"])
	response := httptest.NewRecorder()
	router.ServeHTTP(response, create)
	var first issueDeletionView
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &first) != nil || first.ID == "" ||
		first.AssigneeUserID != member || first.ProjectID != projectA || first.DeletionAllowed || first.ClosureAllowed {
		t.Fatalf("unexpected Scylla issue creation response: %d %s", response.Code, response.Body.String())
	}
	var second issueDeletionView
	response = check(http.MethodPost, collection, domain.Issue{Title: "second project issue", ProjectID: projectB}, otherToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &second); err != nil || second.ID == "" || second.ProjectID != projectB {
		t.Fatalf("second project issue was not created: %v", err)
	}

	var page issueListPage
	response = check(http.MethodGet, collection+"?limit=1", nil, viewerToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || page.Total != 1 || len(page.Items) != 1 || page.Items[0].ID != first.ID {
		t.Fatalf("scoped pagination leaked or lost an issue: %v", err)
	}
	if len(store.requested) != 1 || !slices.Contains(store.requested[0], projectA) ||
		slices.Contains(store.requested[0], projectB) || store.global != 0 {
		t.Fatal("filtered HTTP listing did not call the actual project-scoped Scylla query")
	}
	var deniedList []issueDeletionView
	response = check(http.MethodGet, collection+"?projectId="+projectB, nil, viewerToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &deniedList); err != nil || len(deniedList) != 0 || len(store.requested) != 1 {
		t.Fatal("explicit access to another project's catalog was not hidden")
	}

	detailPath := collection + "/" + first.ID
	check(http.MethodGet, detailPath, nil, otherToken, http.StatusForbidden)
	note := domain.IssueComment{Body: "member comment retained in ScyllaDB"}
	check(http.MethodPost, detailPath+"/comments", note, viewerToken, http.StatusForbidden)
	check(http.MethodPost, detailPath+"/comments", note, memberToken, http.StatusOK)
	edit := first.Issue
	edit.Title = "edited first project issue"
	check(http.MethodPut, collection, edit, viewerToken, http.StatusForbidden)
	check(http.MethodPut, collection, edit, memberToken, http.StatusOK)
	edit.ProjectID, edit.AssigneeUserID = projectB, other
	check(http.MethodPut, collection, edit, memberToken, http.StatusForbidden)
	dependencies.workflowReader = nil
	check(http.MethodPut, collection, edit, ownerToken, http.StatusServiceUnavailable)
	dependencies.workflowReader = workflows
	check(http.MethodPut, collection, edit, ownerToken, http.StatusOK)

	check(http.MethodGet, detailPath, nil, viewerToken, http.StatusForbidden)
	check(http.MethodPost, detailPath+"/comments", note, memberToken, http.StatusForbidden)
	response = check(http.MethodGet, collection+"?projectId="+projectA, nil, viewerToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &deniedList); err != nil || len(deniedList) != 0 || store.global != 0 {
		t.Fatal("stale project candidate made the moved issue visible after revocation")
	}
	response = check(http.MethodGet, collection+"?projectId="+projectB, nil, otherToken, http.StatusOK)
	var nowVisible []issueDeletionView
	if err := json.Unmarshal(response.Body.Bytes(), &nowVisible); err != nil || len(nowVisible) != 2 ||
		!slices.ContainsFunc(nowVisible, func(v issueDeletionView) bool {
			return v.ID == first.ID && v.ProjectID == projectB && v.Title == edit.Title
		}) ||
		!slices.ContainsFunc(nowVisible, func(v issueDeletionView) bool { return v.ID == second.ID && v.ProjectID == projectB }) {
		t.Fatal("current project did not inherit the moved issue in its scoped listing")
	}

	var detail struct {
		Issue    issueDeletionView
		Images   []issuestore.Image
		Comments []domain.IssueComment
	}
	response = check(http.MethodGet, detailPath, nil, otherToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &detail); err != nil || detail.Issue.ProjectID != projectB ||
		detail.Issue.Title != edit.Title || len(detail.Comments) != 1 || detail.Comments[0].Body != note.Body ||
		len(detail.Images) != 1 || detail.Images[0].Name != "scylla-issue.png" {
		t.Fatalf("moving an issue lost its edited content or attachments: %v", err)
	}
	imagePath := detailPath + "/images/" + detail.Images[0].ID
	check(http.MethodGet, imagePath, nil, viewerToken, http.StatusForbidden)
	response = check(http.MethodGet, imagePath, nil, otherToken, http.StatusOK)
	if !bytes.Equal(response.Body.Bytes(), pngImage.Bytes()) || response.Header().Get("Content-Type") != "image/png" ||
		response.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatal("authorized image download did not retain the original bytes and privacy headers")
	}
}
