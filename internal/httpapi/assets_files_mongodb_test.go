// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
)

func TestMongoAssetsHTTPFileAuthorizationAndBytes(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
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
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	newUser := func(login string) (int64, string) {
		t.Helper()
		user, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		raw := "fixture-http-asset-" + login
		hash := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: hex.EncodeToString(hash[:])}); err != nil {
			t.Fatal(err)
		}
		return user.ID, "Bearer " + raw
	}
	owner, ownerAuth := newUser("asset-owner")
	viewer, viewerAuth := newUser("asset-viewer")
	_, outsiderAuth := newUser("asset-outsider")
	project := domain.Project{ID: "asset-project", Name: "Fixture", OwnerID: owner, Members: []domain.ProjectMember{{UserID: viewer, Role: domain.ProjectRoleViewer}}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	skill := domain.SkillDefinition{ID: "binary-skill", Name: "Fixture skill", ProjectID: project.ID}
	if err := assets.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	mcp := domain.MCPServerDefinition{ID: "owner-mcp", Name: "Fixture MCP", Scope: "personal", OwnerUserID: owner,
		Command: "fixture", Environment: map[string]string{"FIXTURE_SECRET": "fixture-private-mcp-value"}}
	if _, err := assets.SaveMCPServers(assetstore.MCPServerChange{Definition: mcp}); err != nil {
		t.Fatal(err)
	}
	d := &deps{accountStore: accounts, tokenStore: tokens, projectAccess: projects}
	catalog := &catalogHandlers{deps: d, assetStore: assets}
	mcpRoutes := &mcpHandlers{deps: d, assetStore: assets}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	router.POST("/api/skills/:id/files", catalog.skillFiles)
	router.GET("/api/skills/:id/files/*path", catalog.skillFile)
	router.DELETE("/api/skills/:id/files/*path", catalog.skillFile)
	router.POST("/api/mcp-servers/:id/files", mcpRoutes.mcpFiles)
	router.GET("/api/mcp-servers/:id/files/*path", mcpRoutes.mcpFile)
	router.DELETE("/api/mcp-servers/:id/files/*path", mcpRoutes.mcpFile)

	const (
		skillRoute = "/api/skills/binary-skill/files"
		mcpRoute   = "/api/mcp-servers/owner-mcp/files"
		path       = "blob.bin"
	)
	binary := bytes.Repeat([]byte{0, 127, 255, 10}, (256<<10)+8) // Skill body spans MongoDB chunks.
	upload := func(route, auth string, body []byte) *httptest.ResponseRecorder {
		t.Helper()
		var input bytes.Buffer
		w := multipart.NewWriter(&input)
		addFilePart(w, "files", path, body)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, route, &input)
		req.Header.Set("Content-Type", w.FormDataContentType())
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	if reply := upload(skillRoute, viewerAuth, binary); reply.Code != http.StatusForbidden {
		t.Fatalf("project viewer upload: %d", reply.Code)
	}
	skillReply := upload(skillRoute, ownerAuth, binary)
	if skillReply.Code != http.StatusOK {
		t.Fatalf("owner skill upload: %d %s", skillReply.Code, skillReply.Body.String())
	}
	var saved domain.SkillDefinition
	digest := sha256.Sum256(binary)
	if err := json.Unmarshal(skillReply.Body.Bytes(), &saved); err != nil || len(saved.FileRefs) != 1 ||
		saved.FileRefs[0].Size != int64(len(binary)) || saved.FileRefs[0].SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("skill file receipt differs from upload: %v", err)
	}
	reply := requestWithHeaders(t, router, http.MethodGet, skillRoute+"/"+path, nil, map[string]string{"Authorization": viewerAuth})
	if reply.Code != http.StatusOK || !bytes.Equal(reply.Body.Bytes(), binary) {
		t.Fatalf("authorized skill bytes: %d", reply.Code)
	}
	reply = requestWithHeaders(t, router, http.MethodGet, skillRoute+"/"+path, nil, map[string]string{"Authorization": outsiderAuth})
	if reply.Code != http.StatusForbidden {
		t.Fatalf("outsider read skill file: %d", reply.Code)
	}
	mcpBytes := binary[:1<<20]
	reply = upload(mcpRoute, ownerAuth, mcpBytes)
	if reply.Code != http.StatusOK || strings.Contains(reply.Body.String(), mcp.Environment["FIXTURE_SECRET"]) || !strings.Contains(reply.Body.String(), domain.MaskedSecretValue) {
		t.Fatalf("MCP upload status or secret masking failed: %d", reply.Code)
	}
	reply = upload(mcpRoute, outsiderAuth, mcpBytes)
	if reply.Code != http.StatusForbidden {
		t.Fatalf("outsider replaced personal MCP file: %d", reply.Code)
	}
	reply = requestWithHeaders(t, router, http.MethodGet, mcpRoute+"/"+path, nil, map[string]string{"Authorization": ownerAuth})
	if reply.Code != http.StatusOK || !bytes.Equal(reply.Body.Bytes(), mcpBytes) {
		t.Fatalf("authorized MCP bytes: %d", reply.Code)
	}
	reply = requestWithHeaders(t, router, http.MethodDelete, mcpRoute+"/"+path, nil, map[string]string{"Authorization": ownerAuth})
	if reply.Code != http.StatusOK {
		t.Fatalf("authorized MCP file deletion: %d", reply.Code)
	}
	reply = requestWithHeaders(t, router, http.MethodGet, mcpRoute+"/"+path, nil, map[string]string{"Authorization": ownerAuth})
	if reply.Code != http.StatusNotFound {
		t.Fatalf("deleted MCP body remained visible: %d", reply.Code)
	}
}
