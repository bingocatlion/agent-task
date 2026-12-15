package httpapi

import (
	"errors"
	"log"
	"mime"
	"net/http"

	"agentflow/internal/domain"
	"agentflow/internal/preview"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

// previewsHandlers owns the run preview plane: the preview host middleware
// mounted before routing, preview lookup by run, and preview session
// lifecycle. Runner-machine upload endpoints stay on runnersHandlers.
type previewsHandlers struct {
	*deps
}

func (h *previewsHandlers) previewHost() gin.HandlerFunc {
	return func(c *gin.Context) {
		svc := h.engine.Preview()
		if svc == nil || !svc.Enabled() {
			c.Next()
			return
		}
		if _, _, ok := preview.ParsePreviewPath(c.Request.URL.Path); !ok {
			if target, stray := svc.StrayNavigationTarget(c.Request); stray {
				c.Redirect(http.StatusSeeOther, target)
				c.Abort()
				return
			}
			c.Next()
			return
		}
		svc.ServeHTTP(c.Writer, c.Request)
		c.Abort()
	}
}

// previewRun uses the same selected Run authority as the route guard. If the
// guard missed the Run, authorize it again before consulting the Preview store.
func (h *previewsHandlers) previewRun(c *gin.Context) (*preview.Service, string, bool) {
	svc := h.engine.Preview()
	if svc == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "preview is not enabled"})
		return nil, "", false
	}
	if cached, exists := c.Get(runAccessContextKey); exists {
		if access, valid := cached.(runstore.Access); valid {
			return svc, access.ID, true
		}
	}
	access, found, err := h.runAccessStore().RunAccess(c.Param("id"))
	if err != nil {
		respond(c, err)
		return nil, "", false
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return nil, "", false
	}
	path := c.FullPath()
	write := c.Request.Method != http.MethodGet && guardedRunWrites[path]
	previewRead := !write && (path == "/api/runs/:id/preview" || path == "/api/runs/:id/preview/download")
	return svc, access.ID, h.authorizeStoredRun(c, access, write, previewRead)
}

func (h *previewsHandlers) findRunPreview(c *gin.Context) (*preview.Service, domain.RunPreview, bool) {
	svc, runID, allowed := h.previewRun(c)
	if !allowed {
		return nil, domain.RunPreview{}, false
	}
	record, found := svc.PreviewByRun(runID)
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "preview not found"})
		return nil, domain.RunPreview{}, false
	}
	return svc, record, true
}

func (h *previewsHandlers) runPreview(c *gin.Context) {
	_, p, ok := h.findRunPreview(c)
	if ok {
		c.JSON(http.StatusOK, publicPreview(p))
	}
}

func (h *previewsHandlers) downloadRunPreview(c *gin.Context) {
	svc, p, ok := h.findRunPreview(c)
	if !ok {
		return
	}
	runID := p.RunID
	file, err := svc.OpenDownload(c.Request.Context(), p)
	if err != nil {
		switch {
		case errors.Is(err, preview.ErrPreviewNotReady):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		case errors.Is(err, preview.ErrPreviewExpired):
			c.JSON(http.StatusGone, gin.H{"error": err.Error()})
		case errors.Is(err, preview.ErrPreviewNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "preview bundle not found"})
		default:
			log.Printf("preview download %s: %v", runID, err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "preview download failed"})
		}
		return
	}
	defer file.Close()
	name := "preview-" + runID + ".zip"
	c.Header("Content-Type", "application/zip")
	c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name}))
	c.Header("Cache-Control", "private, no-store")
	c.Header("X-Content-Type-Options", "nosniff")
	http.ServeContent(c.Writer, c.Request, name, p.UpdatedAt, file)
}

func (h *previewsHandlers) runPreviewSession(c *gin.Context) {
	svc, p, ok := h.findRunPreview(c)
	if !ok {
		return
	}
	var body struct {
		BackendURL *string `json:"backendUrl"`
	}
	if !decodeOptional(c, &body) {
		return
	}
	backendURL := ""
	if body.BackendURL != nil {
		backendURL = *body.BackendURL
	} else {
		backendURL = p.BackendURL
	}
	session, url, err := svc.CreateSession(p, c.Request, backendURL)
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, domain.ErrInvalidPreviewBackendURL) {
			status = http.StatusBadRequest
		}
		c.JSON(status, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]any{
		"id":         session.ID,
		"previewId":  session.PreviewID,
		"url":        url,
		"backendUrl": session.BackendURL,
		"expiresAt":  session.ExpiresAt,
	})
}

func (h *previewsHandlers) updatePreviewBackend(c *gin.Context) {
	svc, p, ok := h.findRunPreview(c)
	if !ok {
		return
	}
	var body struct {
		BackendURL string `json:"backendUrl"`
	}
	if !decode(c, &body) {
		return
	}
	updated, err := svc.SetPreviewBackend(p.ID, body.BackendURL)
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, domain.ErrInvalidPreviewBackendURL) {
			status = http.StatusBadRequest
		}
		c.JSON(status, map[string]string{"error": err.Error()})
		return
	}
	resp := map[string]any{
		"preview": publicPreview(updated),
	}
	if updated.Serveable() {
		session, url, err := svc.CreateSession(updated, c.Request, updated.BackendURL)
		if err == nil {
			resp["session"] = map[string]any{
				"id":         session.ID,
				"previewId":  session.PreviewID,
				"url":        url,
				"backendUrl": session.BackendURL,
				"expiresAt":  session.ExpiresAt,
			}
		}
	}
	c.JSON(http.StatusOK, resp)
}

func (h *previewsHandlers) deletePreviewSession(c *gin.Context) {
	svc, runID, allowed := h.previewRun(c)
	if !allowed {
		return
	}
	record, ok := svc.PreviewByRun(runID)
	if !ok {
		respond(c, nil)
		return
	}
	respond(c, svc.RevokeSessionForPreview(record.ID, c.Param("sid")))
}

func (h *previewsHandlers) deletePreview(c *gin.Context) {
	svc, p, ok := h.findRunPreview(c)
	if ok {
		respond(c, svc.DeletePreview(p))
	}
}

func publicPreview(p domain.RunPreview) map[string]any {
	out := map[string]any{
		"id":             p.ID,
		"runId":          p.RunID,
		"kind":           p.Kind,
		"status":         p.Status,
		"sourcePath":     p.SourcePath,
		"entryFile":      p.EntryFile,
		"spaFallback":    p.SPAFallback,
		"backendUrl":     p.BackendURL,
		"fileCount":      p.FileCount,
		"compressedSize": p.CompressedSize,
		"expandedSize":   p.ExpandedSize,
		"expiresAt":      p.ExpiresAt,
		"lastAccessedAt": p.LastAccessedAt,
		"createdAt":      p.CreatedAt,
		"updatedAt":      p.UpdatedAt,
	}
	if p.ErrorText != "" {
		out["error"] = p.ErrorText
	}
	return out
}
