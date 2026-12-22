// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"

	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func (h *runsHandlers) acknowledgeRunFailure(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	user, err := h.resolveRequestUser(c.Request, true)
	if err != nil {
		runInboxUnavailable(c)
		return
	}
	if user == nil || user.ID <= 0 || user.IsGuest {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	store, ok := h.runHTTPStorage().(*repo.RunsRepo)
	if !ok || h.executionProjectID != "" || (!store.SQLiteActionInboxAvailable() && !store.PostgresFailureAcknowledgementsAvailable()) {
		c.JSON(http.StatusServiceUnavailable, gin.H{"code": "execution_inbox_backend_unavailable", "error": "run failure acknowledgement is unavailable for this storage"})
		return
	}
	var request runstore.RunFailureAcknowledgement
	if !decode(c, &request) {
		return
	}
	var receipt runstore.RunFailureReceipt
	if store.PostgresFailureAcknowledgementsAvailable() {
		receipt, err = store.AcknowledgePostgresRunFailure(c.Request.Context(), c.Param("id"), user.ToDomain(), request)
	} else {
		receipt, err = store.AcknowledgeSQLiteRunFailure(c.Request.Context(), c.Param("id"), user.ToDomain(), request)
	}
	switch {
	case err == nil:
		c.JSON(http.StatusOK, receipt)
	case errors.Is(err, runstore.ErrRunFailureInvalid):
		c.JSON(http.StatusBadRequest, gin.H{"code": "run_failure_invalid", "error": "invalid run failure acknowledgement"})
	case errors.Is(err, runstore.ErrRunFailureForbidden):
		c.JSON(http.StatusForbidden, gin.H{"code": "run_failure_denied", "error": "run failure acknowledgement denied"})
	case errors.Is(err, runstore.ErrRunFailureNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
	case errors.Is(err, runstore.ErrRunFailureStale):
		c.JSON(http.StatusConflict, gin.H{"code": "run_failure_stale", "error": "run failure changed before acknowledgement"})
	default:
		runInboxUnavailable(c)
	}
}
