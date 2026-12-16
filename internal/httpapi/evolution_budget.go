// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

const budgetUnavailable = "项目 RSI Token 预算暂不可用"

// Overview and SOP views still contain primary evolution data. A selected
// project membership must never grant access to those primary records.
func (h *evolutionHandlers) requireBudgetView(c *gin.Context, projectID string) bool {
	return h.requirePrimaryEvolutionProject(c, projectID) && (h.projectSettings == nil || h.requireBudgetAccess(c, projectID, false))
}

func (h *evolutionHandlers) requireBudgetAccess(c *gin.Context, projectID string, manage bool) bool {
	return h.requireSelectedEvolutionProject(c, projectID, manage, budgetUnavailable)
}

func (h *evolutionHandlers) requireSelectedEvolutionProject(c *gin.Context, projectID string, manage bool, unavailable string) bool {
	if projectID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请先选择项目"})
		return false
	}
	project, found, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": unavailable})
		return false
	}
	return h.allowEvolutionProject(c, project, found && project.ID == projectID, manage)
}

func (h *evolutionHandlers) putBudget(c *gin.Context) {
	projectID := strings.TrimSpace(c.Query("projectId"))
	var req struct {
		ProjectID         string `json:"projectId"`
		DailyTokenLimit   int64  `json:"dailyTokenLimit"`
		MonthlyTokenLimit int64  `json:"monthlyTokenLimit"`
	}
	if !decode(c, &req) {
		return
	}
	if projectID == "" {
		projectID = strings.TrimSpace(req.ProjectID)
	}
	if !h.requireBudgetAccess(c, projectID, true) {
		return
	}
	if req.DailyTokenLimit < 0 || req.MonthlyTokenLimit < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Token 预算不能为负数"})
		return
	}
	if req.DailyTokenLimit > 0 && req.MonthlyTokenLimit > 0 && req.MonthlyTokenLimit < req.DailyTokenLimit {
		c.JSON(http.StatusBadRequest, gin.H{"error": "每月 Token 预算不能小于每日 Token 预算"})
		return
	}
	now := time.Now().UTC()
	cfg := domain.EvoBudgetConfig{
		DailyTokenLimit:   req.DailyTokenLimit,
		MonthlyTokenLimit: req.MonthlyTokenLimit,
		UpdatedAt:         now,
	}
	writer, ok := h.projectAccessStore().(projectstore.EvolutionBudgetWriter)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": budgetUnavailable})
		return
	}
	// Resolve both windows before writing so an unavailable accounting store
	// cannot leave a committed change behind a failed HTTP response.
	status, ok := h.budgetStatus(projectID, now, &cfg)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": budgetUnavailable})
		return
	}
	write := projectstore.EvolutionBudgetUpdate{
		ProjectID:           projectID,
		ActorID:             h.currentUserID(c),
		MayManageAnyProject: !authRequired() || h.isPlatformAdmin(c.Request),
		Budget:              cfg,
	}
	if err := writer.UpdateEvolutionBudget(c.Request.Context(), write); err != nil {
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, status)
}

func (h *evolutionHandlers) readBudget(c *gin.Context, projectID string, now time.Time) (domain.EvoBudgetStatus, bool) {
	project, found := h.executionProject(projectID)
	if found {
		if status, ok := h.budgetStatus(projectID, now, project.EvolutionBudget); ok {
			return status, true
		}
	}
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": budgetUnavailable})
	return domain.EvoBudgetStatus{}, false
}

// Jobs must pause when the selected budget cannot be checked.
func (h *evolutionHandlers) projectBudgetStatus(projectID string, now time.Time) domain.EvoBudgetStatus {
	project, found := h.executionProject(projectID)
	if found || h.projectSettings == nil {
		if status, ok := h.budgetStatus(projectID, now, project.EvolutionBudget); ok {
			return status
		}
	}
	return domain.EvoBudgetStatus{Exceeded: true, Reason: budgetUnavailable}
}

func (h *evolutionHandlers) budgetStatus(projectID string, now time.Time, cfg *domain.EvoBudgetConfig) (domain.EvoBudgetStatus, bool) {
	var status domain.EvoBudgetStatus
	// A partial override would mix one project's budget with another store's runs.
	if (h.projectSettings == nil) != (h.runHTTP == nil) {
		return status, false
	}
	usage, ok := h.runHTTPStorage().(runstore.EvolutionReplayUsage)
	if !ok {
		return status, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	now = now.UTC()
	if cfg != nil {
		status.DailyTokenLimit = max(0, cfg.DailyTokenLimit)
		status.MonthlyTokenLimit = max(0, cfg.MonthlyTokenLimit)
	}
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	if used, err := usage.EvolutionReplayTokensSince(projectID, dayStart); err == nil {
		status.DailyUsedTokens = used
	} else if h.runHTTP != nil {
		return status, false
	}
	if used, err := usage.EvolutionReplayTokensSince(projectID, monthStart); err == nil {
		status.MonthlyUsedTokens = used
	} else if h.runHTTP != nil {
		return status, false
	}
	if status.DailyTokenLimit > 0 && status.DailyUsedTokens >= status.DailyTokenLimit {
		status.DailyExceeded = true
		status.Exceeded = true
		status.Reason = fmt.Sprintf("项目今日 RSI Token 预算已用尽（%d / %d）", status.DailyUsedTokens, status.DailyTokenLimit)
	}
	if status.MonthlyTokenLimit > 0 && status.MonthlyUsedTokens >= status.MonthlyTokenLimit {
		status.MonthlyExceeded = true
		status.Exceeded = true
		if status.Reason == "" {
			status.Reason = fmt.Sprintf("项目本月 RSI Token 预算已用尽（%d / %d）", status.MonthlyUsedTokens, status.MonthlyTokenLimit)
		}
	}
	return status, true
}
