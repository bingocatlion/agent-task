package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

// requireProjectWriter limits changes to a project's requirements, roles and
// LOOPs to platform administrators, the project owner and non-viewer members.
// Projects with neither an owner nor members are shared. Authenticated
// requests without a user identity (service tokens) are allowed.
func (d deps) requireProjectWriter(c *gin.Context, projectIDs ...string) bool {
	return d.requireProjectWriterWhen(c, func(user *auth.User) bool {
		if d.currentPlatformAdmin(user.LoginName, user.ID) {
			return true
		}
		for i, id := range projectIDs {
			if id != "" && !slices.Contains(projectIDs[:i], id) && !d.projectMemberWrites(id, user.ID) {
				return false
			}
		}
		return true
	})
}

func (d deps) requireRunDispatchWriter(c *gin.Context, projectID, workflowProject string, pinned bool) bool {
	reader, ok := d.projectAccess.(interface {
		ReadProjectMembership(context.Context, string) (domain.Project, bool, error)
	})
	if !ok || !d.fixedExecution || !pinned || projectID == "" || (workflowProject != "" && workflowProject != projectID) {
		return d.requireProjectWriter(c, projectID, workflowProject)
	}
	return d.requireProjectWriterWhen(c, func(user *auth.User) bool {
		projectWriter := func() bool {
			project, found, err := reader.ReadProjectMembership(c.Request.Context(), projectID)
			return err == nil && found && project.HasWritableMember(user.ID)
		}
		platformAdmin := func() bool { return d.currentPlatformAdmin(user.LoginName, user.ID) }
		// The request's role only picks which independent grant to check first.
		// Both grants still require the current source used by other writes.
		if user.IsPlatformAdmin || repo.IsAllowlistedPlatformAdmin(user.LoginName) {
			return platformAdmin() || projectWriter()
		}
		return projectWriter() || platformAdmin()
	})
}

func (d deps) requireProjectWriterWhen(c *gin.Context, allowed func(*auth.User) bool) bool {
	if !d.authRequired() {
		return true
	}
	user, ok := d.requestUser(c.Request, true)
	if !ok && d.fixedExecution {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return false
	}
	if !ok || allowed(user) {
		return true
	}
	c.JSON(http.StatusForbidden, gin.H{"error": "只有项目成员、项目 Owner 或平台管理员可以修改该项目的内容"})
	return false
}

// Read access does not grant permission to execute agents in a run workspace.
// Keep the same predicate for HTTP writes and assistant execution preparation.
func (d deps) projectWriterAllowed(c *gin.Context, projectID string, userID int64) bool {
	if !d.authRequired() || projectID == "" || d.isPlatformAdmin(c.Request) {
		return true
	}
	return d.projectMemberWrites(projectID, userID)
}

// speakerProjectWriter applies projectWriterAllowed to the speaker of an agent
// tool session, which carries the user instead of an HTTP request.
func (d deps) speakerProjectWriter(projectID string, user domain.User, userID int64) bool {
	if !d.authRequired() || projectID == "" {
		return true
	}
	if login := strings.TrimSpace(user.LoginName); login != "" && d.currentPlatformAdmin(login, userID) {
		return true
	}
	return d.projectMemberWrites(projectID, userID)
}

func (d deps) projectMemberWrites(projectID string, userID int64) bool {
	p, found, err := d.projectAccessStore().ProjectMembership(projectID)
	return err == nil && ((!d.fixedExecution && (!found || projectOpen(p))) || found && p.HasWritableMember(userID))
}

func projectOpen(p domain.Project) bool { return p.OwnerID == 0 && len(p.Members) == 0 }

// projectReadAllowed reports whether r may read project p and its data.
// Platform admins, auth-disabled setups, service tokens without a user
// identity, open projects (neither owner nor members), and project
// owners/members (including viewers) are allowed.
func (d deps) projectReadAllowed(r *http.Request, p domain.Project) bool {
	if !d.authRequired() || d.isPlatformAdmin(r) {
		return true
	}
	user, ok := d.requestUser(r, true)
	if !ok {
		return !d.fixedExecution
	}
	return !d.fixedExecution && projectOpen(p) || p.HasMember(user.ID)
}

// visibleProjectIDSet returns the set of project IDs readable by r and whether
// filtering is active (false for platform admins, service tokens, or when auth
// is disabled).
func (d deps) visibleProjectIDSet(r *http.Request) (map[string]bool, bool) {
	if !d.authRequired() || d.isPlatformAdmin(r) {
		return nil, false
	}
	user, ok := d.requestUser(r, true)
	if !ok {
		return nil, d.fixedExecution
	}
	store := d.projectAccessStore()
	readable := store.ReadableProjectIDs
	if d.fixedExecution {
		if fixed, ok := store.(interface {
			FixedReadableProjectIDs(int64) (map[string]bool, error)
		}); ok {
			readable = fixed.FixedReadableProjectIDs
		} else {
			return map[string]bool{}, true
		}
	}
	allowed, err := readable(user.ID)
	if err != nil {
		return map[string]bool{}, true
	}
	return allowed, true
}

func (d deps) filterVisibleProjects(r *http.Request, projects []domain.Project) []domain.Project {
	if !d.authRequired() || d.isPlatformAdmin(r) {
		return projects
	}
	user, ok := d.requestUser(r, true)
	if !ok {
		if d.fixedExecution {
			return nil
		}
		return projects
	}
	out := make([]domain.Project, 0, len(projects))
	for _, p := range projects {
		if !d.fixedExecution && projectOpen(p) || p.HasMember(user.ID) {
			out = append(out, p)
		}
	}
	return out
}

func (d deps) requireProjectReader(c *gin.Context, projectIDs ...string) bool {
	if !d.authRequired() || d.isPlatformAdmin(c.Request) {
		return true
	}
	user, ok := d.requestUser(c.Request, true)
	if !ok {
		if d.fixedExecution {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		}
		return !d.fixedExecution
	}
	for _, id := range projectIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		p, found, err := d.projectAccessStore().ProjectMembership(id)
		if err == nil && ((!d.fixedExecution && (!found || projectOpen(p))) || found && p.HasMember(user.ID)) {
			continue
		}
		c.JSON(http.StatusForbidden, gin.H{"error": "只有项目成员、项目 Owner 或平台管理员可以查看该项目的内容"})
		return false
	}
	return true
}

func (d deps) requireRunProjectAccess(c *gin.Context, projectID string, write bool) bool {
	if !d.authRequired() || d.isPlatformAdmin(c.Request) {
		return true
	}
	user, ok := d.requestUser(c.Request, true)
	if !ok {
		if d.fixedExecution {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		}
		return !d.fixedExecution
	}
	project, found, err := d.projectAccessStore().ProjectMembership(projectID)
	if err != nil && d.fixedExecution {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "运行详情暂不可用", "code": "run_access_unavailable"})
		return false
	}
	member := project.HasMember(user.ID)
	if write {
		member = project.HasWritableMember(user.ID)
	}
	if err == nil && found && (!d.fixedExecution && projectOpen(project) || member) {
		return true
	}
	message := "只有项目成员、项目 Owner 或平台管理员可以查看该项目的内容"
	if write {
		message = "只有项目成员、项目 Owner 或平台管理员可以修改该项目的内容"
	}
	c.JSON(http.StatusForbidden, gin.H{"error": message})
	return false
}

func (d deps) workflowVisible(wf domain.WorkflowDefinition, allowedProjects map[string]bool, restricted bool) bool {
	if !restricted || wf.Generic || wf.Shared || strings.TrimSpace(wf.ProjectID) == "" {
		return true
	}
	return allowedProjects[wf.ProjectID]
}

var guardedRunWrites = map[string]bool{
	"/api/runs/:id":                      true,
	"/api/runs/:id/approve":              true,
	"/api/runs/:id/reject":               true,
	"/api/runs/:id/retry":                true,
	"/api/runs/:id/decline-retry":        true,
	"/api/runs/:id/cancel":               true,
	"/api/runs/:id/pause":                true,
	"/api/runs/:id/resume":               true,
	"/api/runs/:id/refresh-sop":          true,
	"/api/runs/:id/pass":                 true,
	"/api/runs/:id/eval":                 true,
	"/api/runs/:id/eval/apply":           true,
	"/api/runs/:id/workspace/takeover":   true,
	"/api/runs/:id/workspace/release":    true,
	"/api/runs/:id/workspace/checkpoint": true,
	"/api/runs/:id/workspace/restore":    true,
	"/api/runs/:id/workspace/file":       true,
	"/api/runs/:id/workspace/terminal":   true,
	"/api/runs/:id/preview/backend":      true,
	"/api/runs/:id/preview":              true,
}

// runWriteGuard limits personal workspace routes to their owner and applies
// project write access to run controls, workspace edits and terminals.
func (d deps) runWriteGuard() gin.HandlerFunc {
	return func(c *gin.Context) {
		id, path := c.Param("id"), c.FullPath()
		if id == "" || !strings.HasPrefix(path, "/api/runs/:id") {
			c.Next()
			return
		}
		run, found, err := d.runAccessStore().RunAccess(id)
		if err != nil {
			if c.Request.Method == http.MethodGet && path == "/api/runs/:id" {
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "运行详情暂不可用", "code": "run_access_unavailable"})
				return
			}
			respond(c, err)
			c.Abort()
			return
		}
		if !found || d.fixedExecution && run.ID != id {
			if d.fixedExecution {
				// A dispatch may publish this ID between the access probe and
				// the handler read. Only access to the exact ID may proceed.
				c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "run not found"})
				return
			}
			c.Next()
			return
		}
		write := c.Request.Method != http.MethodGet && guardedRunWrites[path]
		previewRead := !write && (path == "/api/runs/:id/preview" || path == "/api/runs/:id/preview/download")
		if !d.authorizeStoredRun(c, run, write, previewRead) {
			c.Abort()
			return
		}
		c.Set(runAccessContextKey, run)
		c.Next()
	}
}

const runAccessContextKey = "authorizedRunAccess"

func (d deps) authorizeStoredRun(c *gin.Context, run runstore.Access, write, previewRead bool) bool {
	if run.PersonalWorkspace {
		user, ok := d.requestUser(c.Request, true)
		if !ok || user.ID <= 0 || user.ID != run.ResponsibleUserID {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "无权访问个人工作区"})
			return false
		}
	}
	projectID := run.ProjectID
	if projectID != "" {
		if !d.requireRunProjectAccess(c, projectID, write) {
			return false
		}
	} else if !run.PersonalWorkspace && d.authRequired() && !d.isPlatformAdmin(c.Request) {
		if user, ok := d.requestUser(c.Request, true); !previewRead && ok && run.ResponsibleUserID != user.ID {
			if write {
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "只有运行责任人或平台管理员可以修改该运行"})
			} else {
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "只有项目成员、项目 Owner 或平台管理员可以查看该项目的内容"})
			}
			return false
		}
	}
	return true
}

func (d deps) requirePlatformAdmin(c *gin.Context) bool {
	if !d.authRequired() || d.isPlatformAdmin(c.Request) {
		return true
	}
	if _, ok := d.requestUser(c.Request, true); !ok {
		if d.fixedExecution {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		}
		return !d.fixedExecution
	}
	c.JSON(403, gin.H{"error": "只有平台管理员可以修改平台级配置"})
	return false
}

// assetOwner returns the project of a stored asset and whether it is a
// platform-wide asset that only administrators may change.
func (d deps) assetOwner(kind, id string) (project string, global bool, found bool) {
	if id == "" {
		return "", false, false
	}
	switch kind {
	case "rules":
		if d.assetCatalog != nil {
			v, ok := d.assetCatalog.Rule(id)
			return v.ProjectID, v.ProjectID == "", ok
		}
		v, ok := d.repo.Rule(id)
		return v.ProjectID, v.ProjectID == "", ok
	case "skills":
		if d.assetCatalog != nil {
			v, ok := d.assetCatalog.Skill(id)
			return v.ProjectID, v.ProjectID == "", ok
		}
		v, ok := d.repo.Skill(id)
		return v.ProjectID, v.ProjectID == "", ok
	case "sandboxes":
		catalog := d.sandboxStorage()
		if reserved, err := catalog.IsReservedSandboxID(id); reserved || err != nil {
			return "", true, true
		}
		v, ok := catalog.Sandbox(id)
		return v.ProjectID, v.ProjectID == "", ok
	case "schedule-jobs":
		v, ok := d.scheduleStorage().ScheduleJob(id)
		return v.ProjectID, false, ok
	// TODO(knowledge-legacy-compat): remove with legacy /api/knowledge/submissions routes.
	case "knowledge":
		v, ok := d.repo.KnowledgeSubmission(id)
		return v.ProjectID, false, ok
	}
	return "", false, false
}

// assetWriteGuard applies project membership to catalog assets, project MCP
// servers and schedule jobs, and limits platform-wide assets and sync settings
// to administrators.
func (d deps) assetWriteGuard() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method == http.MethodGet || !d.authRequired() {
			c.Next()
			return
		}
		path := c.FullPath()
		if !d.allowAssetWrite(c, path) {
			c.Abort()
			return
		}
		c.Next()
	}
}

func (d deps) allowAssetWrite(c *gin.Context, path string) bool {
	switch path {
	case "/api/sync/config", "/api/sync/now":
		return d.requirePlatformAdmin(c)
	case "/api/mcp-market/install", "/api/mcp-servers/custom":
		var body struct {
			Scope     string `json:"scope"`
			ProjectID string `json:"projectId"`
		}
		peekJSON(c, &body)
		if strings.TrimSpace(body.Scope) == "personal" {
			return true
		}
		if strings.TrimSpace(body.Scope) != "project" {
			return d.requirePlatformAdmin(c)
		}
		return d.requireProjectWriter(c, strings.TrimSpace(body.ProjectID))
	case "/api/schedule-jobs/:id", "/api/schedule-jobs/:id/run":
		project, _, _ := d.assetOwner("schedule-jobs", c.Param("id"))
		return d.requireProjectWriter(c, project)
	// TODO(knowledge-legacy-compat): remove with legacy /api/knowledge/submissions routes.
	case "/api/knowledge/submissions":
		var body struct {
			ProjectID string `json:"projectId"`
		}
		peekJSON(c, &body)
		return d.requireProjectWriter(c, strings.TrimSpace(body.ProjectID))
	case "/api/knowledge/submissions/:id", "/api/knowledge/submissions/:id/publish", "/api/knowledge/submissions/:id/reject":
		project, _, _ := d.assetOwner("knowledge", c.Param("id"))
		return d.requireProjectWriter(c, project)
	case "/api/skills/:id/files", "/api/skills/:id/files/*path":
		// The file handlers authorize the same definition used for byte access.
		return true
	}
	kind := strings.TrimPrefix(path, "/api/")
	switch kind {
	case "rules", "skills", "sandboxes", "schedule-jobs":
	default:
		return true
	}
	if c.Request.Method == http.MethodDelete {
		return d.allowStoredAsset(c, kind, strings.TrimSpace(c.Query("id")))
	}
	var body struct {
		ID        string `json:"id"`
		ProjectID string `json:"projectId"`
	}
	peekJSON(c, &body)
	id, project := strings.TrimSpace(body.ID), strings.TrimSpace(body.ProjectID)
	if kind == "sandboxes" {
		reserved, err := d.sandboxStorage().IsReservedSandboxID(id)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return false
		}
		if reserved {
			return d.requirePlatformAdmin(c)
		}
	}
	if !d.allowStoredAsset(c, kind, id) {
		return false
	}
	if project == "" && kind != "schedule-jobs" {
		if storedProject, _, found := d.assetOwner(kind, id); found && storedProject != "" {
			return true
		}
		return d.requirePlatformAdmin(c)
	}
	return d.requireProjectWriter(c, project)
}

func (d deps) allowStoredAsset(c *gin.Context, kind, id string) bool {
	project, global, found := d.assetOwner(kind, id)
	if !found {
		return true
	}
	if global {
		return d.requirePlatformAdmin(c)
	}
	return d.requireProjectWriter(c, project)
}

// peekJSON decodes the request body without consuming it for the handler.
func peekJSON(c *gin.Context, v any) {
	if c.Request.Body == nil {
		return
	}
	raw, err := io.ReadAll(c.Request.Body)
	c.Request.Body = io.NopCloser(bytes.NewReader(raw))
	if err == nil {
		_ = json.Unmarshal(raw, v)
	}
}
