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
	"agentflow/internal/runstore"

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
	if _, exists, err := h.projectAccessStore().ProjectMembership(projectID); err != nil {
		respondDispatchRun(c, err)
		return
	} else if !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "project not found"})
		return
	}
	var run domain.Run
	var err error
	if c.Request.Method == http.MethodPost {
		if !h.requireProjectWriter(c, projectID) {
			return
		}
		run, err = h.dispatches.SealRunDispatch(projectID, key)
	} else {
		if !h.requireProjectReader(c, projectID) {
			return
		}
		run, err = h.dispatches.RunForDispatch(projectID, key, "")
	}
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	var settled bool
	if h.native != nil {
		settled, err = h.native.DispatchSettled(c.Request.Context(), run)
	} else {
		settled, err = h.engine.DispatchRunSettled(run)
	}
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
	case errors.Is(err, runstore.ErrRunDispatchNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error(), "code": "dispatch_not_found"})
	case errors.Is(err, runstore.ErrRunDispatchConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "dispatch_conflict"})
	case errors.Is(err, runstore.ErrRunIDAlreadyDispatched):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "run_id_already_dispatched"})
	case errors.Is(err, runstore.ErrRunDispatchForbidden):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error(), "code": "dispatch_project_denied"})
	case errors.Is(err, runstore.ErrRunTargetDenied):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error(), "code": "runner_denied"})
	case errors.Is(err, runstore.ErrRunTargetUnavailable):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "runner_offline"})
	case errors.Is(err, runstore.ErrRunDispatchDeleted):
		c.JSON(http.StatusGone, gin.H{"error": err.Error(), "code": "dispatch_run_deleted"})
	case errors.Is(err, runstore.ErrRunDispatchSealed):
		c.JSON(http.StatusGone, gin.H{"error": err.Error(), "code": "dispatch_key_sealed"})
	default:
		respondDispatchUnavailable(c)
	}
}

func respondDispatchUnavailable(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "dispatch association unavailable", "code": "dispatch_association_unavailable"})
}
