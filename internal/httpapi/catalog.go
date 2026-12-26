package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

type catalogHandlers struct {
	*deps
	notifications *notificationHandlers
	workflowStore workflowstore.Store
	assetStore    assetstore.Store
}

// canManageProjectRepositories mirrors project settings: only the project
// owner or a platform administrator may change its repositories.
func (h *catalogHandlers) canManageProjectRepositories(c *gin.Context, projectID string) bool {
	if !h.authRequired() {
		return true
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录"})
		return false
	}
	if h.isPlatformAdmin(c.Request) {
		return true
	}
	if project, ok := h.executionProject(projectID); ok && project.OwnerID == user.ID {
		return true
	}
	c.JSON(403, gin.H{"error": "只有项目 Owner 或平台管理员可以管理项目仓库"})
	return false
}

func (d deps) repositoryActor(c *gin.Context) repositorystore.Actor {
	actor := repositorystore.Actor{AuthDisabled: !d.authRequired()}
	if actor.AuthDisabled {
		return actor
	}
	if user, ok := d.requestUser(c.Request, true); ok && user != nil {
		actor.UserID = user.ID
		actor.PlatformAdmin = d.isPlatformAdmin(c.Request)
	}
	return actor
}

func (h *catalogHandlers) repositories(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		allowed, restricted := h.visibleProjectIDSet(c.Request)
		c.JSON(200, h.publicRepositories(allowed, restricted))
		return
	}
	if c.Request.Method == http.MethodDelete {
		id := strings.TrimSpace(c.Query("id"))
		if id == "" {
			c.JSON(400, map[string]string{"error": "id is required"})
			return
		}
		existing, found := h.repositoryStorage().Repository(id)
		if found && !h.canManageProjectRepositories(c, existing.ProjectID) {
			return
		}
		if scoped, ok := h.repositoryStorage().(repositorystore.Store); ok {
			if err := scoped.DeleteScopedRepository(c.Request.Context(), existing, h.repositoryActor(c)); err != nil {
				respond(c, err)
				return
			}
			c.JSON(200, gin.H{"status": "deleted"})
			return
		}
		if err := h.repo.DeleteRepository(id); err != nil {
			respond(c, err)
			return
		}
		// 清除引用了该仓库的项目默认仓库设置
		for _, p := range h.executionProjects() {
			if p.DefaultRepositoryID == id {
				p.DefaultRepositoryID = ""
				_ = h.repo.PutProject(p)
			}
		}
		c.JSON(200, map[string]string{"status": "deleted"})
		return
	}
	if c.Request.Method != http.MethodPost && c.Request.Method != http.MethodPut {
		return
	}
	var body struct {
		domain.Repository
		RepoURL string `json:"repoUrl"`
		URL     string `json:"url"`
	}
	if !decode(c, &body) {
		return
	}
	v := body.Repository
	if v.ID == "" {
		v.ID = fmt.Sprintf("repo-%d", time.Now().UnixNano())
	}
	v.ID = strings.TrimSpace(v.ID)
	v.ProjectID = strings.TrimSpace(v.ProjectID)
	v.Name = strings.TrimSpace(v.Name)
	v.GongfengProjectID = strings.TrimSpace(v.GongfengProjectID)
	v.DefaultBranch = strings.TrimSpace(v.DefaultBranch)
	v.WebURL = strings.TrimSpace(v.WebURL)
	v.CloneURL = strings.TrimSpace(v.CloneURL)
	v.IntegrateBranch = domain.NormalizeIntegrateBranch(v.IntegrateBranch)
	existing, exists := h.repositoryStorage().Repository(v.ID)
	if exists && !h.canManageProjectRepositories(c, existing.ProjectID) {
		return
	}
	if !h.canManageProjectRepositories(c, v.ProjectID) {
		return
	}
	if v.WorkBranchNaming != nil {
		naming, err := repo.NormalizeRepositoryWorkBranchNaming(*v.WorkBranchNaming)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		v.WorkBranchNaming = &naming
	} else if exists {
		v.WorkBranchNaming = existing.WorkBranchNaming
	}
	// localPath copies a directory from the executing host into the task
	// workspace, so only platform administrators may set it.
	if h.authRequired() && !h.isPlatformAdmin(c.Request) {
		v.LocalPath = ""
		if exists {
			v.LocalPath = existing.LocalPath
		}
	}
	primary := strings.TrimSpace(body.RepoURL)
	if primary == "" {
		primary = strings.TrimSpace(body.URL)
	}
	sshReference := primary
	if sshReference == "" {
		sshReference = v.CloneURL
	}
	// An explicitly supplied SSH clone address keeps SSH transport.
	githubShorthand := primary != "" && strings.HasPrefix(strings.TrimPrefix(primary, "git clone "), "github:")
	if v.Provider == domain.RepositoryProviderSSH || (gitwork.IsSSHReference(sshReference) && !githubShorthand) {
		remote, err := gitwork.ParseSSHRemote(sshReference)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		// Repository definitions can be saved before SSH is configured. Actual
		// Git operations validate the user's key and the pinned host keys.
		if body.RepoURL != "" && body.URL != "" {
			if other, err := gitwork.ParseSSHRemote(body.URL); err != nil || other.URL != remote.URL {
				c.JSON(http.StatusBadRequest, gin.H{"error": "repoUrl 与 url 指向不同仓库"})
				return
			}
		}
		if !validCLIBaseURL(v.WebURL) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "仓库网页地址必须是无凭据的 HTTP(S) 地址"})
			return
		}
		v.Provider, v.CloneURL, v.GongfengProjectID = domain.RepositoryProviderSSH, remote.URL, ""
		if v.Name == "" {
			v.Name = strings.TrimSuffix(remote.Path[strings.LastIndex(remote.Path, "/")+1:], ".git")
		}
		if v.DefaultBranch == "" {
			v.DefaultBranch = "main"
		}
		h.saveRepository(c, v, existing)
		return
	}
	// One pasted repository reference (web / SSH / clone / git clone)
	// A generic web Git URL uses Git transport without a hosting adapter.
	reference, cloneCommand := strings.CutPrefix(sshReference, "git clone ")
	reference = strings.ToLower(strings.TrimSpace(reference))
	plainHTTP := strings.HasPrefix(reference, "http://")
	_, knownHost := domain.ParseRepositoryURL(sshReference)
	if v.Provider == domain.RepositoryProviderHTTPS || v.Provider == domain.RepositoryProviderHTTP ||
		plainHTTP && cloneCommand || !knownHost && (plainHTTP || strings.HasPrefix(reference, "https://")) {
		remote, name, err := gitwork.GitHTTPRepositoryURL(sshReference)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		for _, candidate := range []string{body.RepoURL, body.URL, v.CloneURL} {
			if candidate == "" {
				continue
			}
			other, _, err := gitwork.GitHTTPRepositoryURL(candidate)
			if err != nil || other != remote {
				c.JSON(http.StatusBadRequest, gin.H{"error": "仓库地址与 cloneUrl 不一致"})
				return
			}
		}
		if !validCLIBaseURL(v.WebURL) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "仓库网页地址必须是不含凭据的 HTTP(S) 地址"})
			return
		}
		endpoint, _ := gitwork.GitHTTPRemoteEndpoint(remote)
		if (v.Provider == domain.RepositoryProviderHTTPS || v.Provider == domain.RepositoryProviderHTTP) && v.Provider != endpoint.Scheme {
			c.JSON(http.StatusBadRequest, gin.H{"error": "仓库地址与所选 HTTP(S) 协议不一致"})
			return
		}
		v.Provider, v.CloneURL, v.GongfengProjectID = endpoint.Scheme, remote, ""
		if v.WebURL == "" {
			v.WebURL = strings.TrimSuffix(remote, ".git")
		}
		if v.Name == "" {
			v.Name = name
		}
		if v.DefaultBranch == "" {
			v.DefaultBranch = "main"
		}
		h.saveRepository(c, v, existing)
		return
	}
	// One pasted repository reference (web / SSH / clone / git clone)
	// is enough. Prefer repoUrl so an SSH paste keeps an SSH clone URL.
	var parsed domain.GongfengRepoInfo
	var parsedOK bool
	for _, candidate := range []string{strings.TrimSpace(body.RepoURL), strings.TrimSpace(body.URL), v.CloneURL, v.WebURL, v.GongfengProjectID} {
		if info, ok := domain.ParseRepositoryURL(candidate); ok {
			parsed, parsedOK = info, true
			break
		}
	}
	// An explicit pasted URL is authoritative. Generated identity/web/clone
	// fields must not silently redirect a correct URL to another repository.
	if primary != "" {
		info, ok := domain.ParseRepositoryURL(primary)
		if !ok {
			c.JSON(400, gin.H{"error": "请填写完整的 GitHub、HTTP(S) 或 Git SSH 仓库地址"})
			return
		}
		if body.RepoURL != "" && body.URL != "" {
			other, ok := domain.ParseRepositoryURL(body.URL)
			if !ok || other.Project != info.Project {
				c.JSON(400, gin.H{"error": "repoUrl 与 url 指向不同仓库"})
				return
			}
		}
		parsed, parsedOK = info, true
		v.GongfengProjectID = info.Project
		v.WebURL = info.WebURL
		v.CloneURL = info.CloneURL
	}
	// A link-shaped project id that fails to parse (github.com, malformed URL)
	// is rejected loudly: storing it as a project path would silently break
	// sync, branching and MR calls. Bare paths and numeric ids stay compatible.
	if v.GongfengProjectID != "" {
		if info, ok := domain.ParseRepositoryURL(v.GongfengProjectID); ok {
			v.GongfengProjectID = info.Project
		} else if info, ok := domain.ParseGongfengRepoURL(v.GongfengProjectID); ok && !strings.ContainsAny(v.GongfengProjectID, ":@") {
			// An explicit legacy project ID is different from a pasted repoUrl.
			v.GongfengProjectID = info.Project
			if !parsedOK {
				parsed, parsedOK = info, true
			}
		} else if !strings.HasPrefix(v.GongfengProjectID, "github:") && !domain.IsSafeGongfengProjectID(v.GongfengProjectID) {
			c.JSON(400, map[string]string{"error": "仓库链接无法识别：请提供有效的 GitHub 仓库地址"})
			return
		}
	}
	if parsedOK {
		if v.GongfengProjectID == "" {
			v.GongfengProjectID = parsed.Project
		}
		if v.WebURL == "" {
			v.WebURL = parsed.WebURL
		}
		if v.CloneURL == "" {
			v.CloneURL = parsed.CloneURL
		}
		if v.Name == "" {
			v.Name = parsed.Name
		}
	}
	if v.GongfengProjectID != "" {
		if v.WebURL == "" {
			v.WebURL = "https://" + domain.GongfengRepositoryHost() + "/" + v.GongfengProjectID
		}
		if v.CloneURL == "" {
			v.CloneURL = v.WebURL + ".git"
		}
		if v.Name == "" {
			v.Name = v.GongfengProjectID[strings.LastIndex(v.GongfengProjectID, "/")+1:]
		}
	}
	if v.ProjectID == "" || v.Name == "" || v.GongfengProjectID == "" {
		c.JSON(400, map[string]string{"error": "请提供 projectId 和 GitHub 仓库地址 repoUrl，名称和仓库标识会自动识别"})
		return
	}
	if strings.HasPrefix(v.GongfengProjectID, "github:") {
		v.Provider = "github"
		if v.DefaultBranch == "" {
			v.DefaultBranch = "main"
		}
	}
	if v.Provider == "" {
		v.Provider = "gongfeng"
	}
	if v.Provider != "gongfeng" && v.Provider != "github" {
		c.JSON(400, map[string]string{"error": "provider must be github or gongfeng"})
		return
	}
	if v.DefaultBranch == "" {
		v.DefaultBranch = "master"
	}
	if domain.URLHasCredentials(v.WebURL) {
		c.JSON(400, map[string]string{"error": "webUrl 不能包含账号、密码或 Token，请去掉 @ 前的部分"})
		return
	}
	if v.CloneURL != "" {
		if domain.URLHasCredentials(v.CloneURL) {
			c.JSON(400, map[string]string{"error": "cloneUrl 不能包含账号、密码或 Token，请去掉 @ 前的部分，并在个人配置中填写 Git Token"})
			return
		}
		if err := gitwork.ValidateRemoteURL(v.CloneURL, !h.authRequired() || h.isPlatformAdmin(c.Request)); err != nil {
			c.JSON(400, map[string]string{"error": "cloneUrl 无效：" + err.Error()})
			return
		}
	}
	h.saveRepository(c, v, existing)
}

func (h *catalogHandlers) publicRepositories(allowed map[string]bool, restricted bool) []domain.Repository {
	repositories := h.repositoryStorage().Repositories()
	if restricted {
		visible := make([]domain.Repository, 0, len(repositories))
		for _, repository := range repositories {
			if repository.ProjectID == "" || allowed[repository.ProjectID] {
				visible = append(visible, repository)
			}
		}
		repositories = visible
	}
	return domain.PublicRepositories(repositories)
}

func (h *catalogHandlers) saveRepository(c *gin.Context, v, previous domain.Repository) {
	if scoped, ok := h.repositoryStorage().(repositorystore.Store); ok {
		stored, err := scoped.SaveRepository(c.Request.Context(), v, previous, h.repositoryActor(c))
		if err != nil {
			respond(c, err)
			return
		}
		c.JSON(200, domain.PublicRepository(stored))
		return
	}
	if _, ok := h.executionProject(v.ProjectID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "project not found"})
		return
	}
	if err := h.repo.PutRepository(v); err != nil {
		respond(c, err)
		return
	}
	stored, _ := h.repositoryStorage().Repository(v.ID)
	c.JSON(200, domain.PublicRepository(stored))
}

func (h *catalogHandlers) repository(c *gin.Context) {
	repository, ok := h.repositoryStorage().Repository(c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, map[string]string{"error": "repository not found"})
		return
	}
	if !h.requireProjectReader(c, repository.ProjectID) {
		return
	}
	c.JSON(http.StatusOK, domain.PublicRepository(repository))
}

func respondCatalogAssetWrite(c *gin.Context, err error) {
	if errors.Is(err, assetstore.ErrChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	respond(c, err)
}

func (h *catalogHandlers) agents(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		agents := h.assetStore.Agents()
		if allowedProjects, restricted := h.visibleProjectIDSet(c.Request); restricted {
			agents = readableAgents(agents, allowedProjects)
		}
		if projectID := strings.TrimSpace(c.Query("projectId")); projectID != "" {
			agents = filterAgentsForProject(agents, projectID)
		}
		c.JSON(200, agents)
		return
	}
	if c.Request.Method == http.MethodPut {
		var v domain.AgentDefinition
		if decode(c, &v) && v.ID != "" {
			v.ID, v.ProjectID = strings.TrimSpace(v.ID), strings.TrimSpace(v.ProjectID)
			existing, hadExisting := h.assetStore.Agent(v.ID)
			if hadExisting {
				// A role without a project is platform-wide: every project can
				// use it, so only administrators may change it, as for rules
				// and skills (assetWriteGuard).
				if strings.TrimSpace(existing.ProjectID) == "" && !h.requirePlatformAdmin(c) {
					return
				}
				if v.ProjectID == "" {
					v.ProjectID = strings.TrimSpace(existing.ProjectID)
				}
				if existing.ProjectID != "" && existing.ProjectID != v.ProjectID {
					c.JSON(http.StatusConflict, map[string]string{"error": "角色标识已被其他项目使用"})
					return
				}
			} else if err := domain.ValidateResourceID(v.ID); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": "角色" + err.Error()})
				return
			}
			if v.ProjectID == "" {
				c.JSON(http.StatusBadRequest, map[string]string{"error": "角色需要 projectId"})
				return
			}
			if _, ok := h.executionProject(v.ProjectID); !ok {
				c.JSON(http.StatusNotFound, map[string]string{"error": "project not found"})
				return
			}
			if !h.requireProjectWriter(c, v.ProjectID) {
				return
			}
			if err := validateCatalogAgentExecutor(&v); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if err := domain.ValidateVerificationGates(v.Verification); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if hadExisting && existing.Shared && !v.Shared && h.sharedScheduleReferences("agent", v.ID) {
				c.JSON(http.StatusConflict, map[string]string{"error": "该角色仍被共享任务引用，不能取消共享"})
				return
			}
			if v.Version == 0 {
				v.Version = 1
			}
			if err := h.assetStore.SaveAgent(v, existing); err != nil {
				respondCatalogAssetWrite(c, err)
				return
			}
			if h.repo != nil && hadExisting && existing.Prompt != v.Prompt {
				source, note := catalogEditSource(c.Request.Context())
				var uid int64
				if user, ok := h.requestUser(c.Request, true); ok {
					uid = user.ID
				}
				_, _, _ = h.repo.RecordAssetEdit(domain.EvoAssetAgent, v.ID, existing.Prompt, v.Prompt, source, note, uid)
			}
			stored, _ := h.assetStore.Agent(v.ID)
			c.JSON(200, stored)
		}
	}
}

// requireAgentWriter allows changes to a stored role. Project roles follow
// project write access; platform-wide roles (no project) are shared by every
// project and are limited to platform administrators.
func (h *catalogHandlers) requireAgentWriter(c *gin.Context, agent domain.AgentDefinition) bool {
	if strings.TrimSpace(agent.ProjectID) == "" {
		return h.requirePlatformAdmin(c)
	}
	return h.requireProjectWriter(c, agent.ProjectID)
}

func validateCatalogAgentExecutor(agent *domain.AgentDefinition) error {
	agent.ExecutorID = strings.TrimSpace(agent.ExecutorID)
	agent.Model = strings.TrimSpace(agent.Model)
	agent.Effort = strings.TrimSpace(agent.Effort)
	if agent.ExecutorID == "" {
		if (agent.Model == "" || agent.Model == "default") && agent.Effort == "" {
			agent.Model = ""
			return nil
		}
		// Old API callers could pin a CodeBuddy model or effort using only its ID.
		agent.ExecutorID = "codebuddy"
	}
	executor, ok := repo.BuiltInExecutor(agent.ExecutorID)
	if !ok {
		return fmt.Errorf("不支持的 CLI：%s", agent.ExecutorID)
	}
	return domain.ValidateAgentEffort(agent.Effort, executor.Kind)
}

func readableAgents(agents []domain.AgentDefinition, allowedProjects map[string]bool) []domain.AgentDefinition {
	visible := make([]domain.AgentDefinition, 0, len(agents))
	for _, agent := range agents {
		if agent.Shared || agent.ProjectID == "" || allowedProjects[agent.ProjectID] {
			visible = append(visible, agent)
		}
	}
	return visible
}

func filterAgentsForProject(agents []domain.AgentDefinition, projectID string) []domain.AgentDefinition {
	out := make([]domain.AgentDefinition, 0, len(agents))
	for _, agent := range agents {
		owner := strings.TrimSpace(agent.ProjectID)
		if owner == projectID || (owner != "" && agent.Shared) {
			out = append(out, agent)
		}
	}
	return out
}

func (h *catalogHandlers) validateWorkflowAgentScopes(workflow domain.WorkflowDefinition) error {
	scopes, ok := h.assetStore.(assetstore.WorkflowAgentScopes)
	if !ok {
		return fmt.Errorf("workflow role scope validation unavailable")
	}
	return scopes.ValidateWorkflowAgentScopes(context.Background(), workflow)
}

func (h *catalogHandlers) agent(c *gin.Context) {
	id := c.Param("id")
	current, ok := h.assetStore.Agent(id)
	if !ok {
		c.JSON(404, map[string]string{"error": "agent not found"})
		return
	}
	if c.Request.Method == http.MethodGet && !current.Shared && !h.requireProjectReader(c, current.ProjectID) {
		return
	}
	if c.Request.Method != http.MethodGet && c.FullPath() != "/api/agents/:id/clone" && !h.requireAgentWriter(c, current) {
		return
	}
	history, scopedHistory := h.assetStore.(assetstore.AgentRevisionSnapshots)
	readRevision := func(revisionID string) (domain.DefinitionRevision, bool, error) {
		if scopedHistory {
			return history.AgentRevisionForSnapshot(current, revisionID)
		}
		revision, ok := h.assetStore.AgentRevision(id, revisionID)
		return revision, ok, nil
	}
	switch c.FullPath() {
	case "/api/agents/:id":
		if c.Request.Method == http.MethodDelete {
			if current.Shared {
				c.JSON(http.StatusConflict, map[string]string{"error": "共享状态的角色不能删除，请先取消共享"})
				return
			}
			if referencing := workflowstore.NamesUsingAgent(h.workflowStore, current); len(referencing) > 0 {
				c.JSON(http.StatusConflict, map[string]string{"error": fmt.Sprintf("角色仍被 %d 个流程引用（%s），请先解除引用", len(referencing), strings.Join(referencing, ", "))})
				return
			}
			if err := h.assetStore.DeleteAgent(id); err != nil {
				respond(c, err)
				return
			}
			c.Status(http.StatusNoContent)
			return
		}
		c.JSON(200, current)
	case "/api/agents/:id/revisions":
		if scopedHistory {
			revisions, err := history.AgentRevisionsForSnapshot(current)
			if err != nil {
				respondCatalogAssetWrite(c, err)
				return
			}
			c.JSON(http.StatusOK, revisions)
			return
		}
		c.JSON(200, h.assetStore.AgentRevisions(id))
	case "/api/agents/:id/revisions/:rev":
		revision, ok, err := readRevision(c.Param("rev"))
		if err != nil {
			respondCatalogAssetWrite(c, err)
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, map[string]string{"error": "agent revision not found"})
			return
		}
		c.JSON(http.StatusOK, revision)
	case "/api/agents/:id/revisions/:rev/restore":
		revisionID := c.Param("rev")
		revision, ok, err := readRevision(revisionID)
		if err != nil {
			respondCatalogAssetWrite(c, err)
			return
		}
		if !ok {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "agent revision not found"})
			return
		}
		var restored domain.AgentDefinition
		if json.Unmarshal(revision.Payload, &restored) != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid agent revision"})
			return
		}
		if current.Shared && !restored.Shared && h.sharedScheduleReferences("agent", id) {
			c.JSON(http.StatusConflict, map[string]string{"error": "该角色仍被共享任务引用，不能取消共享"})
			return
		}
		var stored domain.AgentDefinition
		if scopedHistory {
			stored, err = history.RestoreAgentRevisionForSnapshot(current, revisionID)
		} else {
			stored, err = h.assetStore.RestoreAgentRevision(revisionID)
		}
		if err != nil {
			respondCatalogAssetWrite(c, err)
			return
		}
		c.JSON(200, stored)
	case "/api/agents/:id/clone":
		var req struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			ProjectID string `json:"projectId"`
		}
		if !decode(c, &req) {
			return
		}
		if req.ID == "" || req.Name == "" {
			c.JSON(400, map[string]string{"error": "id and name are required"})
			return
		}
		if _, exists := h.assetStore.Agent(req.ID); !exists {
			if err := domain.ValidateResourceID(req.ID); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": "角色" + err.Error()})
				return
			}
		}
		v := current
		targetProject := strings.TrimSpace(req.ProjectID)
		if _, ok := h.executionProject(targetProject); !ok {
			c.JSON(http.StatusNotFound, map[string]string{"error": "project not found"})
			return
		}
		if !h.requireProjectWriter(c, targetProject) {
			return
		}
		taken, exists := h.assetStore.Agent(req.ID)
		if exists && !h.requireAgentWriter(c, taken) {
			return
		}
		userID := int64(0)
		if user, ok := h.requestUser(c.Request, true); ok {
			userID = user.ID
		}
		sourceWritable := h.projectWriterAllowed(c, v.ProjectID, userID)
		if !v.Shared && !sourceWritable {
			project, ok := h.executionProject(v.ProjectID)
			if !ok || userID <= 0 || !slices.ContainsFunc(project.Members, func(member domain.ProjectMember) bool {
				return member.UserID == userID
			}) {
				c.JSON(http.StatusForbidden, gin.H{"error": "无权复制源项目中未共享的角色"})
				return
			}
		}
		if v.Shared && sourceWritable {
			if err := h.shareAgentAssets(v); err != nil {
				respond(c, err)
				return
			}
		}
		mcpServers, err := h.cloneAgentMCPServers(v.MCPServers, targetProject, userID, func(projectID string) bool {
			_, exists := h.executionProject(projectID)
			return exists && h.projectWriterAllowed(c, projectID, userID)
		})
		if err != nil {
			if errors.Is(err, errPersonalMCPCloneRequiresLogin) {
				c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
			} else {
				respondMCPWriteError(c, err)
			}
			return
		}
		v.ID, v.Name = req.ID, req.Name
		v.ProjectID = targetProject
		v.MCPServers = mcpServers
		v.Shared = false
		v.Version = 1
		v.UpdatedAt = time.Time{}
		if err := h.assetStore.SaveAgent(v, taken); err != nil {
			respondCatalogAssetWrite(c, err)
			return
		}
		stored, _ := h.assetStore.Agent(v.ID)
		c.JSON(201, stored)
	default:
		c.Status(http.StatusNotFound)
	}
}

func (h *catalogHandlers) shareAgentAssets(agent domain.AgentDefinition) error {
	return h.assetStore.ShareAgentAssets(agent)
}

var errPersonalMCPCloneRequiresLogin = errors.New("复制包含个人 MCP 的角色前请先登录")

func (h *catalogHandlers) cloneAgentMCPServers(ids []string, projectID string, userID int64, canCopyProject func(string) bool) ([]string, error) {
	out := make([]string, 0, len(ids))
	var changes []assetstore.MCPServerChange
	for _, id := range ids {
		source, ok := h.assetStore.MCPServer(id)
		if !ok {
			continue
		}
		switch source.Scope {
		case "personal":
			if userID <= 0 {
				return nil, errPersonalMCPCloneRequiresLogin
			}
			if source.OwnerUserID == userID {
				out = append(out, source.ID)
			}
			continue
		case "project":
			if source.ProjectID == projectID {
				out = append(out, source.ID)
				continue
			}
		default:
			continue
		}
		if source.MarketID != "" {
			servers := h.assetStore.MCPServers()
			index := slices.IndexFunc(servers, func(existing domain.MCPServerDefinition) bool {
				return existing.Scope == "project" && existing.ProjectID == projectID && existing.MarketID == source.MarketID
			})
			if index >= 0 {
				out = append(out, servers[index].ID)
				continue
			}
		}
		if !canCopyProject(source.ProjectID) {
			// A market entry carries no project settings. Install it from
			// the catalog when the source project's copy is not readable.
			if source.MarketID != "" {
				if installed, _, err := installMarketMCPForProject(h.assetStore, h.executionProject, nil, source.MarketID, projectID); err == nil {
					if !slices.Contains(out, installed.ID) {
						out = append(out, installed.ID)
					}
				} else if !errors.Is(err, errMCPMarketItemMissing) {
					return nil, err
				}
			}
			continue
		}
		source.ID = destinationMCPInstallID(h.assetStore, h.mcpInstallIDKey(), "clone-"+source.ID, "project", projectID)
		if slices.Contains(out, source.ID) {
			continue
		}
		if _, exists := h.assetStore.MCPServer(source.ID); !exists {
			source.ProjectID, source.OwnerUserID = projectID, 0
			changes = append(changes, assetstore.MCPServerChange{Definition: source})
		}
		out = append(out, source.ID)
	}
	if len(changes) > 0 {
		if _, err := h.assetStore.SaveMCPServers(changes...); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// normalizeGlobalRule keeps workflow bindings only while the rule is global.
// Each id must be a LOOP this project can run: its own, a shared LOOP, or a
// generic template. Turning the switch off drops the bindings.
func normalizeGlobalRule(st workflowstore.Reader, v *domain.RuleDefinition) error {
	if v == nil {
		return nil
	}
	if !v.Global {
		v.WorkflowIDs = nil
		return nil
	}
	seen := map[string]struct{}{}
	ids := make([]string, 0, len(v.WorkflowIDs))
	for _, raw := range v.WorkflowIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		wf, ok := st.Workflow(id)
		if !ok {
			return fmt.Errorf("LOOP %q 不存在", id)
		}
		if !wf.Generic && wf.ProjectID != v.ProjectID && !wf.Shared {
			return fmt.Errorf("LOOP %q 不属于当前项目", id)
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	v.WorkflowIDs = ids
	return nil
}

func (h *catalogHandlers) rules(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		items := h.assetStore.Rules()
		if h.fixedExecution {
			if allowed, restricted := h.visibleProjectIDSet(c.Request); restricted {
				items = slices.DeleteFunc(items, func(item domain.RuleDefinition) bool {
					return item.ProjectID != "" && !item.Shared && !allowed[item.ProjectID]
				})
			}
		}
		if projectID := strings.TrimSpace(c.Query("projectId")); projectID != "" {
			items = filterOwnedByProject(items, projectID, func(item domain.RuleDefinition) string { return item.ProjectID })
		}
		c.JSON(200, items)
		return
	}
	if c.Request.Method == http.MethodDelete {
		h.deleteCatalogAsset(c, "规则", "rule not found", func(id string) (bool, bool) {
			item, ok := h.assetStore.Rule(id)
			return item.Shared, ok
		}, func(id string) []string { return h.agentNamesReferencing("rule", id) }, "角色", h.assetStore.DeleteRule)
		return
	}
	if c.Request.Method == http.MethodPut {
		var v domain.RuleDefinition
		if decode(c, &v) {
			v.ID, v.ProjectID = strings.TrimSpace(v.ID), strings.TrimSpace(v.ProjectID)
			if v.ID == "" || v.Name == "" || v.ProjectID == "" {
				c.JSON(400, map[string]string{"error": "id, name and projectId are required"})
				return
			}
			if _, ok := h.executionProject(v.ProjectID); !ok {
				c.JSON(404, map[string]string{"error": "project not found"})
				return
			}
			existing, hadExisting := h.assetStore.Rule(v.ID)
			if hadExisting && existing.ProjectID != "" && existing.ProjectID != v.ProjectID {
				c.JSON(409, map[string]string{"error": "rule id is already used by another project"})
				return
			} else if hadExisting && existing.Shared && !v.Shared && h.sharedAgentReferences("rule", v.ID) {
				c.JSON(409, map[string]string{"error": "该规则仍被共享角色引用，不能取消共享"})
				return
			}
			if err := normalizeGlobalRule(h.workflowCatalog(), &v); err != nil {
				c.JSON(400, map[string]string{"error": err.Error()})
				return
			}
			if err := h.assetStore.SaveRule(v, existing); err != nil {
				respondCatalogAssetWrite(c, err)
				return
			}
			if h.repo != nil && hadExisting && existing.Content != v.Content {
				source, note := catalogEditSource(c.Request.Context())
				var uid int64
				if user, ok := h.requestUser(c.Request, true); ok {
					uid = user.ID
				}
				_, _, _ = h.repo.RecordAssetEdit(domain.EvoAssetRule, v.ID, existing.Content, v.Content, source, note, uid)
			}
			respond(c, nil)
		}
	}
}
func (h *catalogHandlers) skills(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		items := h.assetStore.Skills()
		if h.fixedExecution {
			if allowed, restricted := h.visibleProjectIDSet(c.Request); restricted {
				items = slices.DeleteFunc(items, func(item domain.SkillDefinition) bool {
					return item.ProjectID != "" && !item.Shared && !allowed[item.ProjectID]
				})
			}
		}
		if projectID := strings.TrimSpace(c.Query("projectId")); projectID != "" {
			items = filterOwnedByProject(items, projectID, func(item domain.SkillDefinition) string { return item.ProjectID })
		}
		c.JSON(200, items)
		return
	}
	if c.Request.Method == http.MethodDelete {
		h.deleteCatalogAsset(c, "技能", "skill not found", func(id string) (bool, bool) {
			item, ok := h.assetStore.Skill(id)
			return item.Shared, ok
		}, func(id string) []string { return h.agentNamesReferencing("skill", id) }, "角色", h.assetStore.DeleteSkill)
		return
	}
	if c.Request.Method == http.MethodPut {
		var v domain.SkillDefinition
		if decode(c, &v) {
			v.ID, v.ProjectID = strings.TrimSpace(v.ID), strings.TrimSpace(v.ProjectID)
			if v.ID == "" || v.Name == "" || v.ProjectID == "" {
				c.JSON(400, map[string]string{"error": "id, name and projectId are required"})
				return
			}
			if _, ok := h.executionProject(v.ProjectID); !ok {
				c.JSON(404, map[string]string{"error": "project not found"})
				return
			}
			existing, ok := h.assetStore.Skill(v.ID)
			if ok && existing.ProjectID != "" && existing.ProjectID != v.ProjectID {
				c.JSON(409, map[string]string{"error": "skill id is already used by another project"})
				return
			} else if ok && existing.Shared && !v.Shared && (h.sharedAgentReferences("skill", v.ID) || h.sharedScheduleReferences("skill", v.ID)) {
				c.JSON(409, map[string]string{"error": "该技能仍被共享角色或共享任务引用，不能取消共享"})
				return
			}
			if ok {
				respondCatalogAssetWrite(c, h.assetStore.SaveSkillMetadata(v, existing))
				return
			}
			v.Files = nil
			v.Source = nil
			err := h.assetStore.CreateSkill(v)
			if errors.Is(err, assetstore.ErrSkillExists) {
				c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
				return
			}
			respond(c, err)
		}
	}
}

func (h *catalogHandlers) sharedAgentReferences(kind, id string) bool {
	for _, agent := range h.assetStore.Agents() {
		if !agent.Shared {
			continue
		}
		refs := agent.Rules
		if kind == "skill" {
			refs = agent.Skills
		}
		if slices.Contains(refs, id) {
			return true
		}
	}
	return false
}

func (h *catalogHandlers) sharedScheduleReferences(kind, id string) bool {
	if h.fixedExecution {
		return false
	}
	items, err := h.repo.SharedScheduleTasks()
	if err != nil {
		return true
	}
	for _, latest := range items {
		versions, err := h.repo.SharedScheduleVersions(latest.ID)
		if err != nil {
			return true
		}
		for _, item := range versions {
			if item.HasAsset(kind, id) {
				return true
			}
		}
	}
	return false
}

func (h *catalogHandlers) deleteCatalogAsset(c *gin.Context, kind, notFound string, lookup func(id string) (shared bool, ok bool), refs func(id string) []string, refKind string, del func(id string) error) {
	id := strings.TrimSpace(c.Query("id"))
	if id == "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "id is required"})
		return
	}
	shared, ok := lookup(id)
	if !ok {
		c.JSON(http.StatusNotFound, map[string]string{"error": notFound})
		return
	}
	if kind == "沙箱" && (id == "local" || id == repo.GenericDockerSandboxID) {
		c.JSON(http.StatusConflict, map[string]string{"error": fmt.Sprintf("内置沙箱 %s 不能删除", id)})
		return
	}
	if shared {
		c.JSON(http.StatusConflict, map[string]string{"error": fmt.Sprintf("共享状态的%s不能删除，请先取消共享", kind)})
		return
	}
	if names := refs(id); len(names) > 0 {
		c.JSON(http.StatusConflict, map[string]string{"error": fmt.Sprintf("%s仍被 %d 个%s引用（%s），请先解除引用", kind, len(names), refKind, strings.Join(names, ", "))})
		return
	}
	if err := del(id); err != nil {
		respond(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *catalogHandlers) agentNamesReferencing(kind, id string) []string {
	var names []string
	for _, agent := range h.assetStore.Agents() {
		refs := agent.Rules
		if kind == "skill" {
			refs = agent.Skills
		}
		for _, ref := range refs {
			if ref == id {
				names = append(names, agent.Name)
				break
			}
		}
	}
	return names
}

func (h *catalogHandlers) workflowNamesReferencingSandbox(id string) []string {
	var names []string
	for _, workflow := range h.workflowStore.Workflows() {
		if workflow.SandboxProfileID == id {
			names = append(names, workflow.Name)
		}
	}
	return names
}

func (h *catalogHandlers) executors(c *gin.Context) {
	c.JSON(200, repo.BuiltInExecutors())
}
func (h *catalogHandlers) sandboxes(c *gin.Context) {
	catalog := h.sandboxStorage()
	if c.Request.Method == http.MethodGet {
		items := catalog.Sandboxes()
		if allowed, restricted := h.visibleProjectIDSet(c.Request); restricted {
			items = readableSandboxes(items, allowed)
		}
		if projectID := strings.TrimSpace(c.Query("projectId")); projectID != "" {
			items = filterEnvironmentAssets(items, projectID, func(item domain.SandboxProfile) (string, bool) { return item.ProjectID, item.Shared })
		}
		c.JSON(200, items)
		return
	}
	if c.Request.Method == http.MethodDelete {
		h.deleteSandbox(c, catalog)
		return
	}
	if c.Request.Method == http.MethodPut {
		var v domain.SandboxProfile
		if decode(c, &v) {
			v.ID, v.ProjectID = strings.TrimSpace(v.ID), strings.TrimSpace(v.ProjectID)
			reserved, err := catalog.IsReservedSandboxID(v.ID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			var existing domain.SandboxProfile
			var exists bool
			save := catalog.PutSandbox
			ctx := c.Request.Context()
			if scoped, ok := catalog.(assetstore.SandboxSaveSnapshots); ok {
				var snapshot assetstore.SandboxDeleteSnapshot
				snapshot, exists, err = scoped.SandboxForDelete(ctx, v.ID)
				existing = snapshot.Profile
				save = func(profile domain.SandboxProfile) error {
					return scoped.SaveSandboxForSnapshot(ctx, profile, snapshot)
				}
			} else {
				existing, exists, err = catalog.LookupWorkflowSandbox(ctx, v.ID)
			}
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "读取沙箱配置失败"})
				return
			}
			if reserved {
				// The built-in profile exposes a synthetic platform owner.
				if v.ProjectID == "" {
					v.ProjectID = existing.ProjectID
				}
			} else if err := h.validateEnvironmentAsset(v.ID, v.Name, v.ProjectID, "沙箱"); err != nil {
				respond(c, err)
				return
			}
			if exists && existing.ProjectID != "" && existing.ProjectID != v.ProjectID {
				c.JSON(http.StatusConflict, map[string]string{"error": "沙箱标识已被其他项目使用"})
				return
			}
			if !v.Shared && (reserved || exists && existing.Shared && h.sharedWorkflowUsesSandbox(v.ID)) {
				c.JSON(http.StatusConflict, map[string]string{"error": "该沙箱仍被共享 LOOP 引用，不能取消共享"})
				return
			}
			respondCatalogAssetWrite(c, save(v))
		}
	}
}

func (h *catalogHandlers) deleteSandbox(c *gin.Context, catalog assetstore.SandboxCatalog) {
	ctx := c.Request.Context()
	id := strings.TrimSpace(c.Query("id"))
	if id == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "id is required"})
		return
	}
	var profile domain.SandboxProfile
	var found bool
	var err error
	remove := catalog.DeleteSandbox
	if snapshots, ok := catalog.(assetstore.SandboxDeleteSnapshots); ok {
		var snapshot assetstore.SandboxDeleteSnapshot
		snapshot, found, err = snapshots.SandboxForDelete(ctx, id)
		profile = snapshot.Profile
		remove = func(string) error {
			err := snapshots.DeleteSandboxForSnapshot(ctx, snapshot)
			if errors.Is(err, assetstore.ErrChanged) {
				return apperr.New(apperr.Conflict, err.Error())
			}
			return err
		}
	} else {
		profile, found, err = catalog.LookupWorkflowSandbox(ctx, id)
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "读取沙箱配置失败"})
		return
	}
	if found {
		reserved, err := catalog.IsReservedSandboxID(id)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "读取沙箱配置失败"})
			return
		}
		if reserved || profile.ProjectID == "" {
			if !h.requirePlatformAdmin(c) {
				return
			}
		} else if !h.requireProjectWriter(c, profile.ProjectID) {
			return
		}
	}
	h.deleteCatalogAsset(c, "沙箱", "sandbox not found", func(string) (bool, bool) {
		return profile.Shared, found
	}, func(string) []string {
		return h.workflowNamesReferencingSandbox(profile.ID)
	}, "流程", func(string) error {
		return remove(profile.ID)
	})
}

func readableSandboxes(items []domain.SandboxProfile, allowed map[string]bool) []domain.SandboxProfile {
	out := make([]domain.SandboxProfile, 0, len(items))
	for _, profile := range items {
		if profile.Shared || profile.ProjectID == "" || allowed[profile.ProjectID] {
			out = append(out, profile)
		}
	}
	return out
}

func filterEnvironmentAssets[T any](items []T, projectID string, scope func(T) (string, bool)) []T {
	out := make([]T, 0, len(items))
	for _, item := range items {
		owner, shared := scope(item)
		if owner == projectID || shared {
			out = append(out, item)
		}
	}
	return out
}

// filterOwnedByProject keeps only items owned by projectID. Unlike
// filterEnvironmentAssets it does not admit shared items from other projects.
// The result is never nil so list endpoints keep returning [] instead of null.
func filterOwnedByProject[T any](items []T, projectID string, owner func(T) string) []T {
	out := make([]T, 0, len(items))
	for _, item := range items {
		if owner(item) == projectID {
			out = append(out, item)
		}
	}
	return out
}

func (h *catalogHandlers) validateEnvironmentAsset(id, name, projectID, kind string) error {
	if id == "" || strings.TrimSpace(name) == "" || projectID == "" {
		return fmt.Errorf("%s 需要 id、name 和 projectId", kind)
	}
	if _, ok, err := h.projectAccessStore().ProjectMembership(projectID); err != nil || !ok {
		return fmt.Errorf("项目不存在")
	}
	return nil
}

func (h *catalogHandlers) sharedWorkflowUsesSandbox(id string) bool {
	for _, workflow := range h.workflowStore.Workflows() {
		if workflow.Shared && workflow.SandboxProfileID == id {
			return true
		}
	}
	return false
}
func (h *catalogHandlers) workflows(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		projectID := strings.TrimSpace(c.Query("projectId"))
		needle := strings.ToLower(strings.TrimSpace(c.Query("q")))
		all := h.workflowStore.Workflows()
		allowedProjects, restricted := h.visibleProjectIDSet(c.Request)
		if !restricted && projectID == "" && needle == "" {
			c.JSON(200, all)
			return
		}
		out := make([]domain.WorkflowDefinition, 0, len(all))
		for _, wf := range all {
			if !h.workflowVisible(wf, allowedProjects, restricted) {
				continue
			}
			if projectID != "" && wf.ProjectID != projectID && !wf.Generic {
				continue
			}
			if needle != "" && !strings.Contains(strings.ToLower(wf.ID+" "+wf.Name+" "+wf.Description), needle) {
				continue
			}
			out = append(out, wf)
		}
		c.JSON(200, out)
		return
	}
	if c.Request.Method == http.MethodPut {
		var v domain.WorkflowDefinition
		if decode(c, &v) && v.ID != "" {
			if h.fixedExecution && v.Preview.Static() {
				fixedExecutionUnavailable(c)
				return
			}
			needsNotificationAccess := workflowHasNotifications(v)
			projectID := v.ProjectID
			previousProjectID := ""
			if previous, exists := h.workflowStore.Workflow(v.ID); exists {
				previousProjectID = previous.ProjectID
				needsNotificationAccess = needsNotificationAccess || workflowHasNotifications(previous)
				if projectID == "" {
					projectID = previous.ProjectID
				}
				if needsNotificationAccess && previousProjectID != projectID && !h.workflowNotificationAccess(c, previousProjectID) {
					return
				}
			}
			if needsNotificationAccess && !h.workflowNotificationAccess(c, projectID) {
				return
			}
			if !h.requireProjectWriter(c, v.ProjectID, previousProjectID) {
				return
			}
			if h.fixedExecution && v.ProjectID == "" && !h.requirePlatformAdmin(c) {
				return
			}
			if previous, exists := h.workflowStore.Workflow(v.ID); exists && previous.Shared && !v.Shared && h.sharedScheduleReferences("sop", v.ID) {
				c.JSON(http.StatusConflict, map[string]string{"error": "该 LOOP 仍被共享任务引用，不能取消共享"})
				return
			}

			if id := v.Preview.SelectedExecutorID(); v.Preview.Static() && id != "" {
				if _, supported := repo.BuiltInExecutor(id); !supported {
					c.JSON(http.StatusBadRequest, gin.H{"error": "前端预览使用了不支持的 CLI：" + id})
					return
				}
			}
			if err := domain.ValidateWorkflowPreparation(v); err != nil {
				c.JSON(400, gin.H{"error": err.Error()})
				return
			}
			if err := domain.ValidateWorkflowKnowledge(v); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if err := domain.ValidateWorkflowMetricStages(v); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if !h.validateWorkflowProjectCredentials(c, v) {
				return
			}
			if _, generic := h.workflowStore.GenericWorkflowByID(v.ID); generic {
				if !h.isPlatformAdmin(c.Request) {
					c.JSON(http.StatusConflict, map[string]string{"error": "通用模板为只读，请先复制到本项目再修改"})
					return
				}
				if _, ok := h.requireWorkflowSandbox(c, v); !ok {
					return
				}
				v, err := domain.AttachPreviewBuild(v)
				if err != nil {
					c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				stored, err := h.workflowStore.UpdateGenericWorkflow(v)
				if err != nil {
					respondWorkflowSaveError(c, err)
					return
				}
				c.JSON(200, stored)
				return
			}
			if err := h.validateWorkflowAgentScopes(v); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			v, err := domain.AttachPreviewBuild(v)
			if err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if err := assetstore.ValidateWorkflowSandbox(c.Request.Context(), v, h.sandboxStorage()); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if v.Version == 0 {
				v.Version = 1
			}
			stored, err := h.workflowStore.SaveWorkflow(v)
			if err != nil {
				respondWorkflowSaveError(c, err)
				return
			}
			c.JSON(200, stored)
		}
	}
}

// requireWorkflowSandbox 校验固定沙箱：标识必填且档案必须存在。
// 校验失败时已写好 400 响应，调用方直接返回即可。
func (h *catalogHandlers) requireWorkflowSandbox(c *gin.Context, wf domain.WorkflowDefinition) (domain.SandboxProfile, bool) {
	if wf.AutoSelectSandbox {
		return domain.SandboxProfile{}, true
	}
	if strings.TrimSpace(wf.SandboxProfileID) == "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "workflow sandboxProfileId is required"})
		return domain.SandboxProfile{}, false
	}
	profile, exists, err := h.sandboxStorage().LookupWorkflowSandbox(c.Request.Context(), wf.SandboxProfileID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "读取沙箱配置失败"})
		return domain.SandboxProfile{}, false
	}
	if !exists {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "sandbox profile not found"})
		return domain.SandboxProfile{}, false
	}
	return profile, true
}

// respondWorkflowSaveError 统一 LOOP 保存失败响应：版本冲突回 409，其余交给 respond。
func respondWorkflowSaveError(c *gin.Context, err error) {
	if strings.Contains(err.Error(), "revision conflict") {
		c.JSON(http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	respond(c, err)
}

func respondWorkflowCloneError(c *gin.Context, err error) {
	if app, ok := apperr.As(err); ok && app.Kind == apperr.Conflict {
		c.JSON(http.StatusBadRequest, gin.H{"error": app.Message})
		return
	}
	respond(c, err)
}

func (h *catalogHandlers) workflow(c *gin.Context) {
	id := c.Param("id")
	// Generic template ids are reserved: the built-in catalog always wins so a
	// legacy store row with the same id can never shadow the template.
	v, ok := h.workflowStore.Workflow(id)
	if !ok {
		c.JSON(404, map[string]string{"error": "workflow not found"})
		return
	}
	if (c.Request.Method == http.MethodGet || c.FullPath() == "/api/workflows/:id/clone") && !v.Generic && !v.Shared && !h.requireProjectReader(c, v.ProjectID) {
		return
	}
	if c.Request.Method != http.MethodGet && workflowHasNotifications(v) && !h.workflowNotificationAccess(c, v.ProjectID) {
		return
	}
	if c.Request.Method != http.MethodGet && c.FullPath() != "/api/workflows/:id/clone" && !h.requireProjectWriter(c, v.ProjectID) {
		return
	}
	switch c.FullPath() {
	case "/api/workflows/:id":
		if c.Request.Method == http.MethodGet {
			c.JSON(200, v)
			return
		}
		if v.Generic {
			// Ordinary users cannot edit or delete a platform template in place.
			// Platform admins save via PUT /api/workflows; delete stays forbidden.
			c.JSON(http.StatusConflict, map[string]string{"error": "通用模板不可删除，平台管理员请直接保存修改"})
			return
		}
		ctx := c.Request.Context()
		active, boundIssues, err := h.workflowDeletionBlockers(ctx, v.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "无法检查 LOOP 的运行和 Issue 引用，请稍后重试"})
			return
		}
		if active > 0 {
			c.JSON(http.StatusConflict, gin.H{"error": "该 LOOP 还有进行中的运行，请先终止后再删除"})
			return
		}
		if len(boundIssues) > 0 {
			c.JSON(409, map[string]string{"error": fmt.Sprintf("该 LOOP 仍被 %d 个未关闭的 Issue 绑定（%s），请先改绑", len(boundIssues), strings.Join(boundIssues, ", "))})
			return
		}
		deleter, ok := h.workflowStore.(workflowstore.SnapshotDeleter)
		if !ok {
			fixedExecutionUnavailable(c)
			return
		}
		if err := deleter.DeleteWorkflowForSnapshot(ctx, v); err != nil {
			respond(c, err)
			return
		}
		c.Status(http.StatusNoContent)
	case "/api/workflows/:id/revisions":
		if scoped, ok := h.workflowStore.(workflowstore.SnapshotStore); ok {
			revisions, err := scoped.WorkflowRevisionsForSnapshot(v)
			if err != nil {
				respond(c, err)
				return
			}
			c.JSON(http.StatusOK, revisions)
			return
		}
		c.JSON(200, h.workflowStore.WorkflowRevisions(id))
	case "/api/workflows/:id/revisions/:rev":
		if revision, ok := h.authorizedWorkflowRevision(c, v); ok {
			c.JSON(http.StatusOK, revision)
		}
	case "/api/workflows/:id/revisions/:rev/restore":
		revision, exists := h.authorizedWorkflowRevision(c, v)
		if !exists {
			return
		}
		var restored domain.WorkflowDefinition
		if json.Unmarshal(revision.Payload, &restored) != nil {
			c.JSON(400, gin.H{"error": "invalid workflow revision"})
			return
		}
		if restored.Generic != v.Generic {
			c.JSON(http.StatusNotFound, gin.H{"error": "revision not found"})
			return
		}
		if v.Generic && !h.isPlatformAdmin(c.Request) {
			c.JSON(http.StatusConflict, gin.H{"error": "通用模板为只读，请先复制到本项目再修改"})
			return
		}
		if h.fixedExecution && restored.Preview.Static() {
			fixedExecutionUnavailable(c)
			return
		}
		if workflowHasNotifications(restored) && !h.workflowNotificationAccess(c, v.ProjectID) {
			return
		}
		if !h.validateWorkflowProjectCredentials(c, restored) {
			return
		}
		if v.Shared && !restored.Shared && h.sharedScheduleReferences("sop", id) {
			c.JSON(http.StatusConflict, map[string]string{"error": "该 LOOP 仍被共享任务引用，不能取消共享"})
			return
		}
		var stored domain.WorkflowDefinition
		var err error
		if scoped, ok := h.workflowStore.(workflowstore.SnapshotStore); ok {
			stored, err = scoped.RestoreWorkflowRevisionForSnapshot(v, c.Param("rev"))
		} else {
			stored, err = h.workflowStore.RestoreWorkflowRevision(c.Param("rev"))
		}
		if err != nil {
			respond(c, err)
			return
		}
		c.JSON(200, stored)
	case "/api/workflows/:id/executor-requirements":
		if !v.Generic {
			c.JSON(http.StatusNotFound, gin.H{"error": "generic template not found"})
			return
		}
		var userID int64
		projectID := strings.TrimSpace(c.Query("projectId"))
		if !h.requireProjectReader(c, projectID) {
			return
		}
		if user, ok := h.requestUser(c.Request, true); ok {
			userID = user.ID
		} else if project, ok := h.executionProject(projectID); ok && !h.authRequired() {
			userID = project.OwnerID
		}
		rows, err := h.engine.SOPExecutorRequirements(v, userID, projectID)
		if err != nil {
			respond(c, err)
			return
		}
		c.Header("Cache-Control", "private, no-store")
		c.JSON(http.StatusOK, rows)
	case "/api/workflows/:id/agents":
		bundles, ok := h.workflowStore.(workflowstore.Templates)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "generic template bundles unavailable"})
			return
		}
		template, ok := bundles.GenericTemplateByWorkflow(id)
		if !ok {
			c.JSON(http.StatusNotFound, map[string]string{"error": "generic template not found"})
			return
		}
		if c.Request.Method == http.MethodGet {
			c.JSON(200, template.Agents)
			return
		}
		if !h.isPlatformAdmin(c.Request) {
			c.JSON(http.StatusConflict, map[string]string{"error": "只有平台管理员可以编辑通用模板角色"})
			return
		}
		var agent domain.AgentDefinition
		if !decode(c, &agent) {
			return
		}
		if err := validateCatalogAgentExecutor(&agent); err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := domain.ValidateVerificationGates(agent.Verification); err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		saved, err := bundles.UpdateGenericAgent(id, agent)
		if err != nil {
			if strings.Contains(err.Error(), "不属于") {
				c.JSON(http.StatusNotFound, map[string]string{"error": err.Error()})
				return
			}
			respond(c, err)
			return
		}
		c.JSON(200, saved)
	case "/api/workflows/:id/publish":
		if !h.validateWorkflowProjectCredentials(c, v) {
			return
		}
		if v.Generic && !h.isPlatformAdmin(c.Request) {
			c.JSON(http.StatusConflict, map[string]string{"error": "通用模板为只读，请先复制到本项目再修改"})
			return
		}
		var stored domain.WorkflowDefinition
		var err error
		if scoped, ok := h.workflowStore.(workflowstore.SnapshotStore); ok {
			stored, err = scoped.PublishWorkflowForSnapshot(v)
		} else if v.Generic {
			stored, err = h.workflowStore.PublishGenericWorkflow(id)
		} else {
			stored, err = h.workflowStore.PublishWorkflow(id)
		}
		if err != nil {
			respond(c, err)
			return
		}
		c.JSON(200, stored)
	case "/api/workflows/:id/clone":
		var req struct {
			ID                string `json:"id"`
			Name              string `json:"name"`
			Owner             string `json:"owner"`
			ProjectID         string `json:"projectId"`
			SandboxProfileID  string `json:"sandboxProfileId"`
			AutoSelectSandbox bool   `json:"autoSelectSandbox"`
		}
		if !decode(c, &req) {
			return
		}
		if req.ID == "" || req.Name == "" {
			c.JSON(400, map[string]string{"error": "id and name are required"})
			return
		}
		// A generic template id is reserved: no clone, whether its source is a
		// regular LOOP or the template itself, may occupy it, otherwise the
		// store row would shadow the built-in catalog entry.
		if _, taken := h.workflowStore.GenericWorkflowByID(req.ID); taken {
			c.JSON(http.StatusConflict, map[string]string{"error": "该 ID 与平台通用模板冲突，请换一个 ID"})
			return
		}
		req.ProjectID = strings.TrimSpace(req.ProjectID)
		if req.ProjectID == "" {
			req.ProjectID = strings.TrimSpace(v.ProjectID)
		}
		taken, _ := h.workflowStore.Workflow(req.ID)
		if !h.requireProjectWriter(c, req.ProjectID, taken.ProjectID) {
			return
		}
		if req.AutoSelectSandbox {
			v.AutoSelectSandbox, v.SandboxProfileID = true, ""
		} else if req.SandboxProfileID != "" {
			profile, ok := h.sandboxStorage().Sandbox(req.SandboxProfileID)
			if !ok || !domain.CatalogVisible(profile.ProjectID, profile.Shared, req.ProjectID) {
				c.JSON(http.StatusBadRequest, map[string]string{"error": "所选运行沙箱已不可用，请刷新后重新选择。"})
				return
			}
			v.AutoSelectSandbox, v.SandboxProfileID = false, profile.ID
		} else if v.Generic && !v.AutoSelectSandbox {
			v.SandboxProfileID = h.genericTemplateSandbox(v.SandboxProfileID, req.ProjectID)
		}
		if v.Generic {
			stored, err := h.adoptGenericWorkflow(v, req.ID, req.Name, req.Owner, req.ProjectID)
			if err != nil {
				respondWorkflowCloneError(c, err)
				return
			}
			c.JSON(http.StatusCreated, stored)
			return
		}
		v.ID, v.Name, v.Owner = req.ID, req.Name, req.Owner
		v.ProjectID = req.ProjectID
		v.Shared = false
		v.ProjectCredentialIDs = nil
		v.Status, v.Version, v.Revision = "draft", 1, 0
		v.CreatedAt, v.UpdatedAt = time.Time{}, time.Time{}
		stored, err := h.workflowStore.SaveWorkflow(v)
		if err != nil {
			respondWorkflowCloneError(c, err)
			return
		}
		c.JSON(201, stored)
	default:
		c.Status(http.StatusNotFound)
	}
}

func (h *catalogHandlers) authorizedWorkflowRevision(c *gin.Context, workflow domain.WorkflowDefinition) (domain.DefinitionRevision, bool) {
	revisionID := c.Param("rev")
	var revision domain.DefinitionRevision
	var found bool
	if scoped, ok := h.workflowStore.(workflowstore.SnapshotStore); ok {
		var err error
		revision, found, err = scoped.WorkflowRevisionForSnapshot(workflow, revisionID)
		if err != nil {
			respond(c, err)
			return domain.DefinitionRevision{}, false
		}
	} else {
		revision, found = h.workflowStore.WorkflowRevision(c.Param("id"), revisionID)
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "revision not found"})
	}
	return revision, found
}

func (h *catalogHandlers) validateWorkflowProjectCredentials(c *gin.Context, wf domain.WorkflowDefinition) bool {
	if len(wf.ProjectCredentialIDs) == 0 {
		return true
	}
	if _, generic := h.workflowStore.GenericWorkflowByID(wf.ID); generic || wf.Generic {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请复制通用模板到当前项目后绑定项目凭据"})
		return false
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil {
		c.JSON(http.StatusForbidden, gin.H{"error": "无权在该 LOOP 中绑定项目凭据"})
		return false
	}
	use, _ := h.projectCredentialAccess(c.Request, wf.ProjectID, user.ID)
	if !use {
		c.JSON(http.StatusForbidden, gin.H{"error": "无权在该 LOOP 中绑定项目凭据"})
		return false
	}
	if _, err := h.authorizedCredentialNames(c.Request, wf.ProjectID, wf.ProjectCredentialIDs, user.ID); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return true
}

func workflowHasNotifications(workflow domain.WorkflowDefinition) bool {
	if len(workflow.Notifications) > 0 {
		return true
	}
	for _, node := range workflow.Nodes {
		if len(node.Notifications) > 0 {
			return true
		}
	}
	return false
}

func (h *catalogHandlers) workflowNotificationAccess(c *gin.Context, projectID string) bool {
	if h.notifications == nil {
		fixedExecutionUnavailable(c)
		return false
	}
	return h.notifications.access(c, projectID, true)
}
