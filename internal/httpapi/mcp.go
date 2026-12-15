package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gin-gonic/gin"
)

type mcpHandlers struct {
	*deps
	assetStore assetstore.MCP
}

func registerMCPConfigurationRoutes(g gin.IRoutes, h *mcpHandlers) {
	g.GET("/api/mcp-servers", h.mcpServers)
	g.PUT("/api/mcp-servers", h.mcpServers)
	g.DELETE("/api/mcp-servers", h.mcpServers)
	g.POST("/api/mcp-servers/import", h.mcpImport)
	g.POST("/api/mcp-servers/:id/files", h.mcpFiles)
	g.GET("/api/mcp-servers/:id/files/*path", h.mcpFile)
	g.DELETE("/api/mcp-servers/:id/files/*path", h.mcpFile)
}

func (h *mcpHandlers) configurationList(c *gin.Context) []domain.MCPServerDefinition {
	userID := int64(0)
	if current, ok := h.requestUser(c.Request, true); ok {
		userID = current.ID
	}
	items := visibleMCPServersForUser(h.assetStore.MCPServers(), userID)
	if !h.fixedExecution {
		return items
	}
	allowed, restricted := h.visibleProjectIDSet(c.Request)
	visible := make([]domain.MCPServerDefinition, 0, len(items))
	for _, server := range items {
		projectID := strings.TrimSpace(server.ProjectID)
		if projectID == "" && server.Scope == "project" {
			continue
		}
		if projectID == "" || !restricted || allowed[projectID] {
			visible = append(visible, server)
		}
	}
	return visible
}

func (h *mcpHandlers) refreshSyncAfterMCPWrite() {
	if !h.fixedExecution && h.repo != nil && h.sync != nil {
		h.configureSync(h.repo.SyncConfig())
	}
}

func (h *mcpHandlers) mcpServers(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodGet:
		c.JSON(http.StatusOK, domain.PublicMCPServers(h.configurationList(c)))
	case http.MethodDelete:
		id := strings.TrimSpace(c.Query("id"))
		server, ok := h.assetStore.MCPServer(id)
		if !ok {
			c.JSON(http.StatusNotFound, map[string]string{"error": "MCP 不存在"})
			return
		}
		if !h.allowMCPServerWrite(c, server) {
			return
		}
		if scoped, ok := h.assetStore.(assetstore.ScopedMCP); ok {
			if err := scoped.DeleteMCPServerForSnapshot(server); err != nil {
				respondMCPWriteError(c, err)
				return
			}
			respond(c, nil)
			return
		}
		if h.fixedExecution {
			fixedExecutionUnavailable(c)
			return
		}
		respond(c, h.assetStore.DeleteMCPServer(id))
	case http.MethodPut:
		var v domain.MCPServerDefinition
		if !decode(c, &v) {
			return
		}
		existing, found := h.assetStore.MCPServer(v.ID)
		if found {
			if !h.allowMCPServerWrite(c, existing) {
				return
			}
			if existing.MarketID != "" {
				c.JSON(http.StatusBadRequest, map[string]string{"error": "市场 MCP 不能直接修改，请移除后重新添加"})
				return
			}
			v.Scope, v.ProjectID, v.OwnerUserID = existing.Scope, existing.ProjectID, existing.OwnerUserID
			v.MarketID, v.IconURL = "", ""
		} else if !h.authorizeMCPDestination(c, &v) {
			return
		}
		saved, err := h.assetStore.SaveMCPServers(assetstore.MCPServerChange{Definition: v, Previous: existing})
		if err != nil {
			respondMCPWriteError(c, err)
			return
		}
		h.refreshSyncAfterMCPWrite()
		c.JSON(http.StatusOK, domain.PublicMCPServer(saved[0]))
	}
}

// allowMCPServerWrite checks the scope of a stored definition.
func (d deps) allowMCPServerWrite(c *gin.Context, server domain.MCPServerDefinition) bool {
	if server.Scope == "personal" {
		user, ok := d.requestUser(c.Request, true)
		if ok && user.ID > 0 && user.ID == server.OwnerUserID {
			return true
		}
		c.JSON(http.StatusForbidden, gin.H{"error": "不能修改其他用户的个人 MCP"})
		return false
	}
	if project := strings.TrimSpace(server.ProjectID); project != "" {
		return d.requireProjectWriter(c, project)
	}
	return d.requirePlatformAdmin(c)
}

func (h *mcpHandlers) authorizeMCPDestination(c *gin.Context, server *domain.MCPServerDefinition) bool {
	server.Scope = strings.TrimSpace(server.Scope)
	if h.fixedExecution {
		if strings.TrimSpace(server.MarketID) != "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "此执行后端不支持保存市场 MCP 配置"})
			return false
		}
		server.ProjectID = strings.TrimSpace(server.ProjectID)
	}
	if server.Scope != "personal" {
		return h.allowMCPServerWrite(c, *server)
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "添加个人 MCP 前请先登录"})
		return false
	}
	server.OwnerUserID = user.ID
	return true
}

func (h *mcpHandlers) mcpImport(c *gin.Context) {
	var raw json.RawMessage
	if !decode(c, &raw) {
		return
	}
	imported, err := domain.ParseMCPImport(raw)
	if err != nil {
		c.JSON(400, map[string]string{"error": err.Error()})
		return
	}
	// One import is one transaction, so a repeated ID would either let the
	// later entry silently overwrite the earlier one (existing ID) or fail
	// with a misleading "changed, refresh" conflict (new ID). The stored ID
	// column compares case-insensitively, so "Demo" and "demo" collide too.
	seen := make(map[string]int, len(imported))
	for i, item := range imported {
		key := strings.ToLower(strings.TrimSpace(item.ID))
		if key == "" {
			continue
		}
		if first, dup := seen[key]; dup {
			c.JSON(400, map[string]string{"error": fmt.Sprintf("第 %d 项与第 %d 项的 id %q 重复，同一次导入中 id 不能重复（不区分大小写）", i+1, first+1, strings.TrimSpace(item.ID))})
			return
		}
		seen[key] = i
	}
	changes := make([]assetstore.MCPServerChange, 0, len(imported))
	for i, item := range imported {
		item.Scope = strings.TrimSpace(item.Scope)
		existing, found := h.assetStore.MCPServer(item.ID)
		if found {
			if !h.allowMCPServerWrite(c, existing) {
				return
			}
			if h.fixedExecution && existing.MarketID != "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": "市场 MCP 不能直接修改，请移除后重新添加"})
				return
			}
			if (existing.Scope == "personal") != (item.Scope == "personal") {
				c.JSON(http.StatusConflict, gin.H{"error": "不能通过导入更改个人 MCP 的范围"})
				return
			}
		}
		if !h.authorizeMCPDestination(c, &item) {
			return
		}
		if err := domain.ValidateMCPServer(item); err != nil {
			c.JSON(400, map[string]string{"error": fmt.Sprintf("第 %d 项无效: %v", i+1, err)})
			return
		}
		changes = append(changes, assetstore.MCPServerChange{Definition: item, Previous: existing})
	}
	saved, err := h.assetStore.SaveMCPServers(changes...)
	if err != nil {
		respondMCPWriteError(c, err)
		return
	}
	h.refreshSyncAfterMCPWrite()
	c.JSON(http.StatusOK, map[string]any{"imported": len(saved), "servers": domain.PublicMCPServers(saved)})
}

func respondMCPWriteError(c *gin.Context, err error) {
	if errors.Is(err, assetstore.ErrMCPImportDuplicateID) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if errors.Is(err, assetstore.ErrMCPServerChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	respond(c, err)
}
