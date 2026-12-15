// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func selectedSQLIssueDispatchReservationRecovery(d *deps) issuestore.DispatchReservationRecovery {
	if d.fixedExecution || d.repo == nil || d.repo.TasksRepo == nil || d.engine == nil ||
		d.engine.FixedRunnerRuntime() || d.issueDispatch != nil {
		return nil
	}
	projects, _ := d.projectAccessStore().(*repo.ProjectsRepo)
	issues, _ := d.issueStorage().(*repo.IssuesRepo)
	runs, _ := d.runHTTPStorage().(*repo.RunsRepo)
	if !d.engine.UsesRelationalRunLifecycle(runs) || issues == nil || issues.DB != d.repo.TasksRepo.DB {
		return nil
	}
	recovery, _ := repo.NewSQLIssueDispatchReservationRecovery(projects, issues, runs)
	return recovery
}

func (h issuesHandlers) recoverIssueDispatchReservation(c *gin.Context) {
	req, ok := h.issueDispatchReservationRequest(c)
	if !ok {
		return
	}
	task, err := h.issueDispatchRecovery.RecoverIssueDispatchReservation(c.Request.Context(), req)
	if err != nil {
		respondIssueDispatchRecoveryError(c, err)
		return
	}
	c.JSON(http.StatusOK, publicTask(task))
}

func (h issuesHandlers) abandonIssueDispatchReservation(c *gin.Context) {
	req, ok := h.issueDispatchReservationRequest(c)
	if !ok {
		return
	}
	command, supported := h.issueDispatchRecovery.(issuestore.DispatchReservationAbandoner)
	if !supported {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "当前执行存储尚未接入需求派发预约释放"})
		return
	}
	var input struct {
		ExpectedGeneration   *int64 `json:"expectedGeneration"`
		Reason               string `json:"reason"`
		LegacyWritersDrained bool   `json:"legacyWritersDrained"`
	}
	if !decode(c, &input) {
		return
	}
	if input.ExpectedGeneration == nil || *input.ExpectedGeneration < 0 || strings.TrimSpace(input.Reason) == "" {
		respond(c, apperr.New(apperr.Invalid, "必须提供预约代次和释放原因"))
		return
	}
	receipt, err := command.AbandonIssueDispatchReservation(c.Request.Context(), issuestore.DispatchReservationAbandonRequest{
		DispatchReservationRecoveryRequest: req,
		ExpectedGeneration:                 *input.ExpectedGeneration,
		Reason:                             strings.TrimSpace(input.Reason),
		LegacyWritersDrained:               input.LegacyWritersDrained,
	})
	if err != nil {
		respondIssueDispatchRecoveryError(c, err)
		return
	}
	c.JSON(http.StatusOK, receipt)
}

func respondIssueDispatchRecoveryError(c *gin.Context, err error) {
	if _, ok := apperr.As(err); !ok {
		err = apperr.New(apperr.Unavailable, "需求派发恢复暂不可用")
	}
	respond(c, err)
}

func (h issuesHandlers) issueDispatchReservationRequest(c *gin.Context) (issuestore.DispatchReservationRecoveryRequest, bool) {
	actor, err := h.resolveRequestCredential(c.Request, true, false)
	if err != nil || actor == nil || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return issuestore.DispatchReservationRecoveryRequest{}, false
	}
	accounts, _ := h.accountStorage().(*repo.UsersRepo)
	if h.issueDispatchRecovery == nil || accounts == nil || accounts.DB != h.repo.TasksRepo.DB {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "当前执行存储尚未接入需求派发补联"})
		return issuestore.DispatchReservationRecoveryRequest{}, false
	}
	issueID, taskID := strings.TrimSpace(c.Param("id")), strings.TrimSpace(c.Param("taskId"))
	if issueID == "" || taskID == "" {
		respond(c, apperr.New(apperr.Invalid, "需要指定需求和任务"))
		return issuestore.DispatchReservationRecoveryRequest{}, false
	}
	projectID, err := h.issueStorage().IssueProjectID(issueID)
	if err != nil {
		respond(c, apperr.New(apperr.Unavailable, "无法读取需求所属项目"))
		return issuestore.DispatchReservationRecoveryRequest{}, false
	}
	if projectID == "" {
		respondIssueContent(c, issuestore.ErrIssueNotFound)
		return issuestore.DispatchReservationRecoveryRequest{}, false
	}
	return issuestore.DispatchReservationRecoveryRequest{
		ProjectID: projectID, IssueID: issueID, TaskID: taskID, ActorID: actor.ID,
		MayRecoverAnyProject: actor.IsPlatformAdmin,
	}, true
}
