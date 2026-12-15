package httpapi

import (
	"fmt"
	"mime/multipart"
	"net/http"
	"path"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gin-gonic/gin"
)

func (h *mcpHandlers) editableMCP(c *gin.Context, id string) (domain.MCPServerDefinition, bool) {
	server, ok := h.assetStore.MCPServer(id)
	if !ok {
		c.JSON(http.StatusNotFound, map[string]string{"error": "MCP 不存在"})
		return server, false
	}
	if !h.allowMCPServerWrite(c, server) {
		return server, false
	}
	if server.MarketID != "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "市场 MCP 不能上传自定义程序"})
		return server, false
	}
	return server, true
}

// mcpFiles accepts a folder upload or ZIP and replaces the MCP source tree.
func (h *mcpHandlers) mcpFiles(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	server, ok := h.editableMCP(c, id)
	if !ok {
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, skillUploadBodyLimit)
	if err := c.Request.ParseMultipartForm(32 << 20); err != nil {
		c.JSON(400, map[string]string{"error": "上传内容无效或超过 65MB 请求上限"})
		return
	}
	form, _ := c.MultipartForm()
	headers := form.File["files"]
	if len(headers) == 0 {
		c.JSON(400, map[string]string{"error": "缺少名为 files 的上传文件"})
		return
	}
	logical := form.Value["paths"]
	if len(logical) > 0 && len(logical) != len(headers) {
		c.JSON(400, map[string]string{"error": "paths 与 files 数量不一致"})
		return
	}
	type plainPart struct {
		path   string
		header *multipart.FileHeader
	}
	var plain []plainPart
	var inputs []assetstore.FileInput
	seen := map[string]bool{}
	for i, header := range headers {
		name := header.Filename
		if i < len(logical) && strings.TrimSpace(logical[i]) != "" {
			name = logical[i]
		}
		if strings.EqualFold(path.Ext(name), ".zip") {
			items, err := readSkillZip(header, seen, domain.MCPFileMaxBytes)
			if err != nil {
				c.JSON(400, map[string]string{"error": err.Error()})
				return
			}
			inputs = append(inputs, items...)
			continue
		}
		clean, err := cleanUploadPath(name)
		if err != nil {
			c.JSON(400, map[string]string{"error": err.Error()})
			return
		}
		plain = append(plain, plainPart{clean, header})
	}
	names := make([]string, len(plain))
	for i, p := range plain {
		names[i] = p.path
	}
	names, err := stripUploadTopDir(names)
	if err != nil {
		c.JSON(400, map[string]string{"error": err.Error()})
		return
	}
	for i := range plain {
		plain[i].path = names[i]
	}
	for _, part := range plain {
		if seen[part.path] {
			c.JSON(409, map[string]string{"error": fmt.Sprintf("上传中存在重复路径 %s", part.path)})
			return
		}
		seen[part.path] = true
		content, err := readBoundedPart(part.header, domain.MCPFileMaxBytes)
		if err != nil {
			c.JSON(400, map[string]string{"error": err.Error()})
			return
		}
		inputs = append(inputs, assetstore.FileInput{Path: part.path, Content: content})
	}
	var total int64
	for _, item := range inputs {
		total += int64(len(item.Content))
	}
	if len(inputs) > domain.MCPMaxFileCount || total > domain.MCPTotalMaxBytes {
		c.JSON(400, map[string]string{"error": "MCP 文件数量或总量超过限制"})
		return
	}
	put := h.assetStore.PutMCPFiles
	if scoped, ok := h.assetStore.(assetstore.MCPFileSnapshots); ok {
		put = func(_ string, files []assetstore.FileInput) error {
			return scoped.PutMCPFilesForSnapshot(server, files)
		}
	}
	if err := put(id, inputs); err != nil {
		respondMCPWriteError(c, err)
		return
	}
	h.respondMCPFiles(c, server)
}

func (h *mcpHandlers) mcpFile(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	filePath := strings.TrimPrefix(c.Param("path"), "/")
	server, ok := h.editableMCP(c, id)
	if !ok {
		return
	}
	if err := domain.ValidateRelativeFilePath(filePath); err != nil {
		c.JSON(400, map[string]string{"error": err.Error()})
		return
	}
	switch c.Request.Method {
	case http.MethodGet:
		get := h.assetStore.MCPFileContent
		if scoped, ok := h.assetStore.(assetstore.MCPFileSnapshots); ok {
			get = func(_, path string) ([]byte, bool) { return scoped.MCPFileContentForSnapshot(server, path) }
		}
		content, ok := get(id, filePath)
		if !ok {
			c.JSON(404, map[string]string{"error": "file not found"})
			return
		}
		c.Header("Content-Disposition", fmt.Sprintf("attachment; filename*=UTF-8''%s", pathEscapeRFC5987(path.Base(filePath))))
		c.Data(200, "application/octet-stream", content)
	case http.MethodDelete:
		remove := h.assetStore.DeleteMCPFile
		if scoped, ok := h.assetStore.(assetstore.MCPFileSnapshots); ok {
			remove = func(_, path string) error { return scoped.DeleteMCPFileForSnapshot(server, path) }
		}
		if err := remove(id, filePath); err != nil {
			respondMCPWriteError(c, err)
			return
		}
		h.respondMCPFiles(c, server)
	default:
		c.JSON(405, map[string]string{"error": "method not allowed"})
	}
}

func (h *mcpHandlers) respondMCPFiles(c *gin.Context, previous domain.MCPServerDefinition) {
	saved, found := h.assetStore.MCPServer(previous.ID)
	if _, scoped := h.assetStore.(assetstore.MCPFileSnapshots); scoped &&
		(!found || saved.Scope != previous.Scope || saved.ProjectID != previous.ProjectID ||
			saved.OwnerUserID != previous.OwnerUserID || saved.MarketID != previous.MarketID) {
		respondMCPWriteError(c, assetstore.ErrMCPServerChanged)
		return
	}
	c.JSON(http.StatusOK, domain.PublicMCPServer(saved))
}
