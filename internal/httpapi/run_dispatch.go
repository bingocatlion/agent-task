// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

var runDispatchKeyPattern = regexp.MustCompile(`^[a-z0-9_-]{1,128}$`)

// dispatchFingerprint records client inputs rather than mutable project or
// workflow defaults. A retry must retrieve the original execution snapshot.
func dispatchFingerprint(userID int64, workflowID, input, runnerID string, knowledgeRefs *[]domain.KnowledgeRef) (string, error) {
	payload, err := json.Marshal(struct {
		UserID        int64
		WorkflowID    string
		Input         string
		RunnerID      string
		KnowledgeRefs *[]domain.KnowledgeRef
	}{userID, workflowID, input, runnerID, knowledgeRefs})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func (h *runsHandlers) runByDispatchKey(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	projectID, key := strings.TrimSpace(c.Query("projectId")), c.Param("key")
	if projectID == "" || !runDispatchKeyPattern.MatchString(key) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "projectId and a valid dispatch key are required"})
		return
	}
	if _, exists := h.repo.Project(projectID); !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "project not found"})
		return
	}
	var run domain.Run
	var err error
	if c.Request.Method == http.MethodPost {
		if !h.requireProjectWriter(c, projectID) {
			return
		}
		run, err = h.repo.SealRunDispatch(projectID, key)
	} else {
		if !h.requireProjectReader(c, projectID) {
			return
		}
		run, err = h.repo.RunForDispatch(projectID, key, "")
	}
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	settled, err := h.engine.DispatchRunSettled(run)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	c.JSON(http.StatusOK, struct {
		domain.Run
		Settled bool `json:"dispatchSettled"`
	}{publicRun(run, false), settled})
}

func respondDispatchRun(c *gin.Context, err error) {
	switch {
	case errors.Is(err, repo.ErrRunDispatchNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error(), "code": "dispatch_not_found"})
	case errors.Is(err, repo.ErrRunDispatchConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "dispatch_conflict"})
	case errors.Is(err, repo.ErrRunDispatchDeleted):
		c.JSON(http.StatusGone, gin.H{"error": err.Error(), "code": "dispatch_run_deleted"})
	case errors.Is(err, repo.ErrRunDispatchSealed):
		c.JSON(http.StatusGone, gin.H{"error": err.Error(), "code": "dispatch_key_sealed"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "dispatch association unavailable"})
	}
}
