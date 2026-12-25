package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/repo"
	"github.com/gin-gonic/gin"
)

type insightsHandlers struct {
	*deps
	store      insightstore.SourceManagement
	authorized insightstore.AuthorizedSourceManagement
}

type insightIngestHandlers struct {
	*deps
	store insightstore.Intake
}

const insightIngestPath = "/api/insights/v1/ingest"

func (h *insightsHandlers) manageProject(c *gin.Context, projectID string) bool {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录"})
		return false
	}
	project, ok := h.executionProject(projectID)
	if !ok {
		c.JSON(404, gin.H{"error": "项目不存在"})
		return false
	}
	if h.isPlatformAdmin(c.Request) || (user.ID > 0 && project.OwnerID == user.ID) {
		return true
	}
	for _, member := range project.Members {
		if member.UserID == user.ID && member.Role == "maintainer" {
			return true
		}
	}
	c.JSON(403, gin.H{"error": "只有项目负责人、维护者或平台管理员可以管理上报数据源"})
	return false
}
func (h *insightsHandlers) sources(c *gin.Context) {
	if c.Request.Method == http.MethodGet {
		if h.authorized != nil {
			actor, ok := h.managementActor(c)
			if !ok {
				return
			}
			sources, err := h.authorized.InsightSourcesForActor(c.Request.Context(), actor, c.Query("projectId"))
			if reportInsightManagementError(c, err) {
				return
			}
			c.JSON(http.StatusOK, sources)
			return
		}
		if !h.manageProject(c, c.Query("projectId")) {
			return
		}
		sources, err := h.store.InsightSources(c.Query("projectId"))
		if err != nil {
			respond(c, err)
			return
		}
		c.JSON(200, sources)
		return
	}
	var input struct {
		ProjectID     string           `json:"projectId"`
		Name          string           `json:"name"`
		UserMappings  map[string]int64 `json:"userMappings"`
		ExpiresInDays int              `json:"expiresInDays"`
	}
	if !decodeInsightJSON(c, &input) {
		return
	}
	if !h.manageProject(c, input.ProjectID) {
		return
	}
	input.Name = strings.TrimSpace(input.Name)
	if input.Name == "" || len(input.Name) > 256 || len(input.UserMappings) > 500 {
		c.JSON(400, gin.H{"error": "名称须为 1–256 字节，用户映射最多 500 项"})
		return
	}
	project, _ := h.executionProject(input.ProjectID)
	for externalID, uid := range input.UserMappings {
		member := uid > 0 && project.OwnerID == uid
		for _, m := range project.Members {
			if m.UserID == uid {
				member = true
			}
		}
		_, exists, err := h.accountStorage().Identity(uid)
		if err != nil {
			respond(c, err)
			return
		}
		if strings.TrimSpace(externalID) == "" || len(externalID) > 128 || !exists || !member {
			c.JSON(400, gin.H{"error": "外部用户须映射到本项目的现有成员或负责人"})
			return
		}
	}
	days := input.ExpiresInDays
	if days == 0 {
		days = 90
	}
	if days < 1 || days > 365 {
		c.JSON(400, gin.H{"error": "有效期须为 1–365 天"})
		return
	}
	token, err := newAPIToken()
	if err != nil {
		respond(c, err)
		return
	}
	token = "afi_" + strings.TrimPrefix(token, "afp_")
	now := time.Now().UTC()
	source := domain.InsightSource{ID: "src-" + randomID(), ProjectID: input.ProjectID, Name: input.Name, UserMappings: input.UserMappings, TokenPrefix: tokenPrefix(token), CreatedAt: now, ExpiresAt: now.Add(time.Duration(days) * 24 * time.Hour)}
	hash := insightTokenHash(token)
	if h.authorized != nil {
		actor, ok := h.managementActor(c)
		if !ok || reportInsightManagementError(c, h.authorized.CreateInsightSourceForActor(c.Request.Context(), actor, source, hash)) {
			return
		}
	} else if err := h.store.CreateInsightSource(source, hash); err != nil {
		respond(c, err)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(201, gin.H{"source": source, "token": token})
}
func (h *insightsHandlers) revokeSource(c *gin.Context) {
	if h.authorized != nil {
		actor, ok := h.managementActor(c)
		if !ok || reportInsightManagementError(c, h.authorized.RevokeInsightSourceForActor(c.Request.Context(), actor, c.Param("id"), time.Now().UTC())) {
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
		return
	}
	source, err := h.store.InsightSource(c.Param("id"))
	if errors.Is(err, insightstore.ErrNotFound) {
		c.JSON(404, gin.H{"error": "数据源不存在"})
		return
	}
	if err != nil {
		respond(c, err)
		return
	}
	if !h.manageProject(c, source.ProjectID) {
		return
	}
	if err := h.store.RevokeInsightSource(source.ID, time.Now().UTC()); err != nil {
		respond(c, err)
		return
	}
	c.JSON(200, gin.H{"ok": true})
}
func (h *insightsHandlers) managementActor(c *gin.Context) (insightstore.ManagementActor, bool) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return insightstore.ManagementActor{}, false
	}
	return insightstore.ManagementActor{UserID: user.ID, LoginName: user.LoginName,
		AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}, true
}

func reportInsightManagementError(c *gin.Context, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, insightstore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "项目或数据源不存在"})
	case errors.Is(err, insightstore.ErrConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	default:
		respond(c, err)
	}
	return true
}

func insightTokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
func decodeInsightJSON(c *gin.Context, dst any) bool {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		var extra any
		if decoder.Decode(&extra) != io.EOF {
			err = errors.New("仅允许一个 JSON 对象")
		}
	}
	if err != nil {
		var sizeErr *http.MaxBytesError
		if errors.As(err, &sizeErr) {
			c.JSON(413, gin.H{"error": "请求不能超过 1 MiB"})
		} else {
			c.JSON(400, gin.H{"error": "无效的上报 JSON: " + err.Error()})
		}
		return false
	}
	return true
}
func (h *insightIngestHandlers) ingest(c *gin.Context) {
	token, ok := bearerToken(c.Request)
	if !ok {
		c.JSON(401, gin.H{"error": "需要数据源 Bearer Token"})
		return
	}
	source, err := h.store.ActiveInsightSource(insightTokenHash(token), time.Now().UTC())
	if errors.Is(err, insightstore.ErrNotFound) {
		c.JSON(401, gin.H{"error": "数据源凭据无效、已过期或撤销"})
		return
	}
	if err != nil {
		respond(c, err)
		return
	}
	if _, ok := h.executionProject(source.ProjectID); !ok {
		c.JSON(403, gin.H{"error": "数据源项目不存在"})
		return
	}
	var input domain.InsightExecution
	if !decodeInsightJSON(c, &input) {
		return
	}
	if reason := validateInsightExecution(&input, time.Now().UTC()); reason != "" {
		c.JSON(400, gin.H{"error": reason})
		return
	}
	if input.ExternalUserID != "" && source.UserMappings[input.ExternalUserID] <= 0 {
		c.JSON(400, gin.H{"error": "externalUserId 未配置用户映射；无责任人时请省略"})
		return
	}
	duplicate, err := h.store.CommitInsightExecution(c.Request.Context(), source.ID, insightTokenHash(token), input)
	if errors.Is(err, insightstore.ErrConflict) {
		c.JSON(409, gin.H{"error": err.Error()})
		return
	}
	if errors.Is(err, insightstore.ErrNotFound) {
		c.JSON(401, gin.H{"error": "数据源凭据已失效"})
		return
	}
	if err != nil {
		respond(c, err)
		return
	}
	status := "accepted"
	code := 201
	if duplicate {
		status = "duplicate"
		code = 200
	}
	c.JSON(code, gin.H{"id": input.ID, "sourceId": source.ID, "status": status})
}
func validateInsightExecution(v *domain.InsightExecution, now time.Time) string {
	return insightstore.NormalizeExecution(v, now)
}

func validateInsightUsageAmounts(u domain.InsightUsage) string {
	return insightstore.ValidateUsageAmounts(u)
}

func registerInsightSourceRoutes(g *gin.Engine, h *insightsHandlers) {
	g.GET("/api/insights/v1/sources", h.sources)
	g.POST("/api/insights/v1/sources", h.sources)
	g.DELETE("/api/insights/v1/sources/:id", h.revokeSource)
}
