package httpapi

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

type assistantControlScopeKey struct{}
type assistantControlScope struct {
	RunID, SessionID, GenerationID string
	MessageIndex                   int
}

func assistantControlScopeFrom(ctx context.Context) assistantControlScope {
	if ctx != nil {
		scope, _ := ctx.Value(assistantControlScopeKey{}).(assistantControlScope)
		return scope
	}
	return assistantControlScope{}
}

func (h *runsHandlers) runControl(c *gin.Context) {
	run, err := h.runHTTPStorage().RunWithNodes(c.Param("id"))
	if err != nil {
		respond(c, err)
		return
	}
	if run.ID == "" {
		c.JSON(404, gin.H{"error": "任务不存在"})
		return
	}
	projectID := run.ExecutionContext.ProjectID
	userID, ok := h.projectRunUser(c, projectID)
	if !ok {
		return
	}
	runnerStopping := false
	if run.PauseRequested && !run.IsWorkspace() && !run.HistoricalGroup() {
		active, err := h.runnerTasks.ActiveRunnerTasksForRun(run.ID)
		if err != nil {
			respond(c, err)
			return
		}
		runnerStopping = len(active) > 0
	}
	canCancel := false
	if commands, ok := h.native.(*scyllaFixedRunCommands); ok && userID > 0 &&
		(!run.CancelRequested && (run.Status == "queued" || run.Status == "running" || run.Status == "waiting")) && h.projectWriterAllowed(c, projectID, userID) {
		canCancel, err = commands.CanCancel(c.Request.Context(), run.ID)
		if err != nil {
			respondDispatchRun(c, err)
			return
		}
	}
	c.Header("Cache-Control", "private, no-store")
	c.JSON(200, h.runControlPayload(run, runnerStopping, canCancel))
}

func (h *runsHandlers) runControlPayload(run domain.Run, runnerStopping, canCancel bool) gin.H {
	mode, reason := "sop", ""
	actions := []string{}
	switch {
	case run.IsWorkspace():
		mode = "workspace"
		reason = "对话工作区按需使用，不执行 LOOP 节点"
	case run.HistoricalGroup():
		reason = "历史角色协作记录，没有可继续的 LOOP 节点"
	default:
		var waiting, rework bool
		fixedRework := h.engine != nil && h.engine.SupportsGateRejection()
		for _, node := range run.Nodes {
			if node == nil || node.Status != "waiting_approval" {
				continue
			}
			waiting = true
			if !h.fixedExecution {
				rework = true
				break
			}
			if fixedRework {
				rejection := runstore.GateRejection{NodeID: node.NodeID, Expected: domain.NodeDecisionExpectation{
					Status: node.Status, Attempt: node.Attempt, ReworkCount: node.ReworkCount,
				}}
				if rejection.Matches(run, node) && rejection.Target(run.WorkflowSnapshot) != "" {
					rework = true
					break
				}
			}
		}
		if waiting {
			actions = append(actions, "runs_approve")
			reason = "有节点等待人工审批"
		}
		if rework {
			actions = append(actions, "runs_reject")
		}
		if run.CancelRequested {
			actions = actions[:0]
			reason = "正在取消运行"
		} else if run.PauseRequested {
			actions = actions[:0]
			switch {
			case runnerStopping || run.Status == "running":
				reason = "正在停止执行中的任务"
			case run.Status == "waiting":
				if !h.fixedExecution {
					actions = append(actions, "runs_resume")
				}
				reason = "LOOP 已暂停"
			}
		}
	}
	if canCancel {
		actions = append(actions, "runs_cancel")
	}
	return gin.H{"runId": run.ID, "projectId": run.ExecutionContext.ProjectID, "mode": mode, "status": run.Status, "pauseRequested": run.PauseRequested, "runnerStopping": runnerStopping, "waitingReason": reason, "allowedActions": actions, "acceptance": run.WorkflowSnapshot.GroupCompletion, "notice": "节点执行完成不等于测试通过或用户验收；以实际记录为准"}
}
func (h *runsHandlers) rejectNonSOPControl(c *gin.Context, id string) bool {
	run, err := h.runHTTPStorage().RunWithNodes(id)
	if err != nil {
		respond(c, err)
		return true
	}
	if run.ID == "" || (!run.IsWorkspace() && !run.HistoricalGroup()) {
		return false
	}
	if _, ok := h.projectRunUser(c, run.ExecutionContext.ProjectID); !ok {
		return true
	}
	c.JSON(409, gin.H{"code": "NON_SOP_RUN", "error": "该记录不执行 LOOP 节点，请使用普通对话工作区或新建 LOOP 运行", "control": h.runControlPayload(run, false, false)})
	return true
}
