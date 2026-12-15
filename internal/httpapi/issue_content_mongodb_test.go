// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"image"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueContentHTTPImagesCommentsAndRoles(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	fixtureUser := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "mongo-issue-http-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create issue fixture account %q: %v", label, err)
		}
		raw := "fixture-issue-api-token-" + label
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := fixtureUser("owner")
	member, memberToken := fixtureUser("member")
	viewer, viewerToken := fixtureUser("viewer")
	_, outsiderToken := fixtureUser("outsider")
	const project = "mongo-http-issue-project"
	if err := projects.PutProject(domain.Project{
		ID: project, Name: "Issue project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	d := &deps{repo: sql, issueStore: issues, projectAccess: projects, projectSettings: projects, accountStore: accounts, tokenStore: tokens}
	h := issuesHandlers{deps: d}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	const collection = "/api/issues"
	router.GET(collection, h.issues)
	router.POST(collection, h.issues)
	router.PUT(collection, h.issues)
	for _, route := range []string{"/:id", "/:id/images/:imageId", "/:id/comments", "/:id/dispatch", "/:id/close"} {
		router.Any(collection+route, h.issue)
	}
	check := func(method, path string, body any, headers map[string]string, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, headers)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response
	}
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	create := func(headers map[string]string, files ...[]byte) *httptest.ResponseRecorder {
		t.Helper()
		var body bytes.Buffer
		multipart := multipart.NewWriter(&body)
		payload, err := json.Marshal(domain.Issue{Title: "MongoDB issue", ProjectID: project, Description: "Original issue description"})
		if err != nil {
			t.Fatal(err)
		}
		if err := multipart.WriteField("issue", string(payload)); err != nil {
			t.Fatal(err)
		}
		for _, image := range files {
			part, err := multipart.CreateFormFile("images", "issue.png")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := part.Write(image); err != nil {
				t.Fatal(err)
			}
		}
		if err := multipart.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, collection, &body)
		req.Header.Set("Content-Type", multipart.FormDataContentType())
		for key, value := range headers {
			req.Header.Set(key, value)
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	if response := create(viewerToken, encoded.Bytes()); response.Code != http.StatusForbidden {
		t.Fatalf("viewer created an issue with images: %d", response.Code)
	}
	if response := create(memberToken, encoded.Bytes(), []byte("unsupported content")); response.Code != http.StatusBadRequest || len(issues.Issues()) != 0 {
		t.Fatalf("invalid second image did not reject the full issue: %d", response.Code)
	}
	var saved issueDeletionView
	response := create(memberToken, encoded.Bytes())
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &saved) != nil ||
		saved.ID == "" || saved.AssigneeUserID != member || saved.ProjectID != project || saved.Number != 1 ||
		saved.DeletionAllowed || saved.ClosureAllowed || saved.DeletionBlock == nil {
		t.Fatalf("unexpected MongoDB issue creation result: %d %s", response.Code, response.Body.String())
	}
	if _, found := sql.Issue(saved.ID); found {
		t.Fatal("the issue was also written to the SQL fallback")
	}
	detail := collection + "/" + saved.ID
	check(http.MethodGet, detail, nil, outsiderToken, http.StatusForbidden)
	var content struct {
		Images   []issuestore.Image    `json:"images"`
		Comments []domain.IssueComment `json:"comments"`
	}
	response = check(http.MethodGet, detail, nil, viewerToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &content); err != nil || len(content.Images) != 1 || content.Images[0].Name != "issue.png" {
		t.Fatalf("viewer did not receive image metadata: %v", err)
	}
	imagePath := detail + "/images/" + content.Images[0].ID
	check(http.MethodGet, imagePath, nil, nil, http.StatusUnauthorized)
	check(http.MethodGet, imagePath, nil, outsiderToken, http.StatusForbidden)
	check(http.MethodGet, detail+"/images/missing", nil, viewerToken, http.StatusNotFound)
	response = check(http.MethodGet, imagePath, nil, viewerToken, http.StatusOK)
	if response.Header().Get("Content-Type") != "image/png" || response.Header().Get("Cache-Control") != "private, no-store" ||
		response.Header().Get("X-Content-Type-Options") != "nosniff" || !bytes.Equal(response.Body.Bytes(), encoded.Bytes()) {
		t.Fatal("the authenticated image response did not preserve type, bytes and privacy headers")
	}
	comment := domain.IssueComment{Body: "A project member comment"}
	check(http.MethodPost, detail+"/comments", comment, viewerToken, http.StatusForbidden)
	check(http.MethodPost, detail+"/comments", comment, memberToken, http.StatusOK)
	edited := saved.Issue
	edited.Title = "Updated issue title"
	check(http.MethodPut, collection, edited, memberToken, http.StatusOK)
	response = check(http.MethodGet, detail, nil, viewerToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &content); err != nil || len(content.Images) != 1 ||
		len(content.Comments) != 1 || content.Comments[0].Body != comment.Body {
		t.Fatalf("editing an issue lost MongoDB content or exposed rejected comments: %v", err)
	}
	if len(sql.Comments(saved.ID)) != 0 {
		t.Fatal("the comment was also written to SQL")
	}
	check(http.MethodGet, collection+"?projectId="+project, nil, viewerToken, http.StatusOK)
	check(http.MethodDelete, detail+"?force=true", nil, ownerToken, http.StatusNotImplemented)
	check(http.MethodPost, detail+"/close", nil, ownerToken, http.StatusNotImplemented)
	check(http.MethodPost, detail+"/dispatch", nil, ownerToken, http.StatusNotImplemented)
	edited.Status = "closed"
	check(http.MethodPut, collection, edited, ownerToken, http.StatusNotImplemented)
	if response := check(http.MethodGet, imagePath, nil, ownerToken, http.StatusOK); !bytes.Equal(response.Body.Bytes(), encoded.Bytes()) {
		t.Fatal("unsupported lifecycle calls disturbed the issue's attachment")
	}

	// A malformed private issue must not break the outsider's projectless
	// listing, but viewers must not receive silently incomplete results.
	if err := issues.PutIssue(domain.Issue{ID: "unassigned-project", Title: "Projectless"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("execution_issues").UpdateOne(ctx, bson.M{"_id": saved.ID},
		bson.M{"$set": bson.M{"payload": []byte("invalid")}}); err != nil {
		t.Fatal(err)
	}
	response = check(http.MethodGet, collection, nil, outsiderToken, http.StatusOK)
	var listed []issueDeletionView
	if err := json.Unmarshal(response.Body.Bytes(), &listed); err != nil || len(listed) != 1 || listed[0].ID != "unassigned-project" {
		t.Fatalf("unexpected outsider list: %s (%v)", response.Body.String(), err)
	}
	response = check(http.MethodGet, collection+"?projectId="+project, nil, outsiderToken, http.StatusOK)
	if err := json.Unmarshal(response.Body.Bytes(), &listed); err != nil || len(listed) != 0 {
		t.Fatalf("private project list returned to outsider: %s (%v)", response.Body.String(), err)
	}
	response = check(http.MethodGet, collection, nil, viewerToken, http.StatusBadRequest)
	if !bytes.Contains(response.Body.Bytes(), []byte("invalid stored issue payload")) {
		t.Fatalf("scoped read error was lost: %s", response.Body.String())
	}
}
