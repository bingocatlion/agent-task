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
	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

func (h *runnersHandlers) probeRunnerModels(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	runner, ok := h.runnerModelOwner(c)
	if !ok {
		return
	}
	var req struct {
		Provider string `json:"provider"`
		UseSaved bool   `json:"useSaved"`
	}
	if !decode(c, &req) {
		return
	}
	provider := strings.TrimSpace(req.Provider)
	if !runnerUsesLocalLogin(runner, provider) {
		c.JSON(http.StatusConflict, cliModelProbeResult{Error: "请先为该 CLI 启用账号登录"})
		return
	}
	var saved []domain.CLIModel
	if req.UseSaved {
		saved = runner.LoginModels[provider]
		if provider == runtime.AgentCLIAntigravity && h.repo != nil && !h.fixedExecution {
			stored, _ := h.repo.User(runner.OwnerUserID)
			saved = assistantEngineCustomModels(stored, provider)
		}
	}
	var authorize runnerWorkspaceAuthorization
	if h.fixedExecution {
		authorize = func(conn *runnerControlConn, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceRequest, error) {
			if conn.ownerUserID != runner.OwnerUserID || conn.sessionHash != runner.SessionTokenHash ||
				!h.currentModelProbeBinding(runner, provider) {
				return domain.RunnerWorkspaceRequest{}, runnerstore.ErrShareForbidden
			}
			return request, nil
		}
	}
	status, result := runnerLoginModelCatalog(c.Request.Context(), h.runnerControls, runner, provider, saved, authorize)
	if h.fixedExecution && status == http.StatusOK && !h.currentModelProbeBinding(runner, provider) {
		c.JSON(http.StatusConflict, cliModelProbeResult{Error: "执行机器绑定或账号登录方式已变更"})
		return
	}
	c.JSON(status, result)
}

func (h *runnersHandlers) currentModelProbeBinding(expected domain.Runner, provider string) bool {
	current, ok := h.runnerRegistry().Runner(expected.ID)
	return ok && current.OwnerUserID == expected.OwnerUserID && current.SessionTokenHash == expected.SessionTokenHash &&
		runnerUsesLocalLogin(current, provider)
}

func (h *runnersHandlers) runnerModelOwner(c *gin.Context) (domain.Runner, bool) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, cliModelProbeResult{Error: "请先登录后管理账号模型"})
		return domain.Runner{}, false
	}
	runner, found := h.runnerRegistry().Runner(strings.TrimSpace(c.Param("id")))
	if !found {
		c.JSON(http.StatusNotFound, cliModelProbeResult{Error: "执行机器不存在"})
		return domain.Runner{}, false
	}
	if runner.OwnerUserID != user.ID {
		c.JSON(http.StatusForbidden, cliModelProbeResult{Error: "只能管理自己绑定的执行机器的账号模型"})
		return domain.Runner{}, false
	}
	return runner, true
}

func runnerHasSeparateLoginModels(provider string) bool {
	return runnerstore.HasSeparateLoginModels(provider)
}

func (h *runnersHandlers) saveRunnerLoginModels(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	runner, ok := h.runnerModelOwner(c)
	if !ok {
		return
	}
	var req struct {
		Provider string            `json:"provider"`
		Models   []domain.CLIModel `json:"models"`
	}
	if !decode(c, &req) {
		return
	}
	provider := strings.TrimSpace(req.Provider)
	if !runnerHasSeparateLoginModels(provider) || req.Models == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请提供 Codex 或 Claude Code 的账号模型目录"})
		return
	}
	if !runnerUsesLocalLogin(runner, provider) {
		c.JSON(http.StatusConflict, gin.H{"error": "请先为该 CLI 启用账号登录"})
		return
	}
	writer, ok := h.runnerRegistry().(runnerstore.OwnedLoginModelWriter)
	if !ok {
		fixedExecutionUnavailable(c)
		return
	}
	saved, err := writer.SetOwnedRunnerLoginModels(c.Request.Context(), runner.ID, runner.OwnerUserID, provider, req.Models)
	switch {
	case err == nil:
		c.JSON(http.StatusOK, runnerViewForUser(saved, runner.OwnerUserID))
	case errors.Is(err, runnerstore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "执行机器不存在"})
	case errors.Is(err, runnerstore.ErrShareForbidden):
		c.JSON(http.StatusForbidden, gin.H{"error": "只能管理自己绑定的执行机器的账号模型"})
	case errors.Is(err, runnerstore.ErrRunnerLocalLoginRequired), errors.Is(err, runnerstore.ErrRegistrationConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "执行机器绑定或账号登录方式已变更"})
	default:
		if _, ok := apperr.As(err); ok {
			respond(c, err)
		} else {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "保存账号模型目录失败"})
		}
	}
}

func runnerLoginModelCatalog(ctx context.Context, controls *runnerControlHub, runner domain.Runner, provider string,
	saved []domain.CLIModel, authorize runnerWorkspaceAuthorization,
) (int, cliModelProbeResult) {
	if models := runnerLoginModelsWithEfforts(provider, saved); len(models) > 0 {
		return http.StatusOK, cliModelProbeResult{Models: models, Source: "saved"}
	}
	if runner.Status != domain.RunnerStatusOnline || !runner.SupportsProvider(provider) || controls == nil {
		return http.StatusServiceUnavailable, cliModelProbeResult{Error: "执行机器或所选 CLI 当前不可用"}
	}
	if !runner.SupportsCLISettings() {
		return http.StatusConflict, cliModelProbeResult{Error: fmt.Sprintf("获取账号模型需要 Runner %s 或以上版本", domain.RunnerVersionCLISettings)}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	request := domain.RunnerWorkspaceRequest{Operation: domain.RunnerWorkspaceOperationLoginModels, ModelProvider: provider}
	var response domain.RunnerWorkspaceResponse
	var err error
	if authorize == nil {
		response, err = controls.requestWorkspace(ctx, runner.ID, request)
	} else {
		// An account catalog is private to the current owner and session.
		// Legacy workspace peer forwarding does not carry that authority.
		response, err = controls.request(ctx, runner.ID, request, false, false, authorize)
	}
	if err != nil {
		return http.StatusServiceUnavailable, cliModelProbeResult{Error: "无法连接执行机器，请稍后重试"}
	}
	if response.Error != "" {
		return http.StatusBadGateway, cliModelProbeResult{Error: response.Error}
	}
	var models []domain.CLIModel
	if err := json.Unmarshal(response.Payload, &models); err != nil {
		return http.StatusBadGateway, cliModelProbeResult{Error: "执行机器返回了无效的模型列表"}
	}
	models = runnerLoginModelsWithEfforts(provider, models)
	if len(models) == 0 {
		return http.StatusOK, cliModelProbeResult{Error: "账号没有返回可用模型，可以手动添加模型"}
	}
	return http.StatusOK, cliModelProbeResult{Models: models, Source: "runner"}
}

func runnerLoginModelsWithEfforts(provider string, models []domain.CLIModel) []domain.CLIModel {
	models = slices.DeleteFunc(slices.Clone(models), func(model domain.CLIModel) bool {
		return model.ID == assistantDefaultModel || model.ID == provider+":"+assistantDefaultModel || !assistantValidEngineModel(model.ID)
	})
	if provider == runtime.AgentCLIAntigravity {
		models = runtime.FoldAgyAccountModels(models)
	}
	for i, model := range models {
		levels := append([]string{}, assistantModelEffortsInCatalog(provider+":"+model.ID, models, true)...)
		if model.ReasoningEfforts != nil {
			models[i].ReasoningEfforts = &levels
		} else {
			models[i].DiscoveredReasoningEfforts = &levels
		}
	}
	return models
}
