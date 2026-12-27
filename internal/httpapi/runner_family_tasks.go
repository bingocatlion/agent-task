// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func registerFixedRunnerFamilyRoutes(g *gin.Engine, runner *runnersHandlers) {
	store, ok := runner.taskStore.(runnertaskstore.FamilyRunnerTasks)
	if !ok || !store.FamilyTasksEnabled() {
		return
	}
	prefix := "/runners/family-tasks"
	g.POST(prefix+"/offer", runner.familyTaskOffer(store))
	for _, action := range []string{"claim", "start", "renew", "control", "events", "complete"} {
		g.POST(prefix+"/:id/"+action, runner.familyTaskAction(store, action))
	}
	g.PUT(prefix+"/:id/output", runner.familyTaskAction(store, "output"))
}

func (h *runnersHandlers) familyTaskOffer(store runnertaskstore.FamilyRunnerTasks) gin.HandlerFunc {
	return func(c *gin.Context) {
		runner, ok := h.runnerSessionAuth(c)
		if !ok {
			return
		}
		var input struct {
			After int64 `json:"after"`
		}
		if !decodeLimit(c, &input, 1024) {
			return
		}
		if input.After < 0 {
			c.Status(http.StatusBadRequest)
			return
		}
		offer, next, err := store.OfferFamilyTask(c.Request.Context(), runner, input.After)
		if err != nil {
			writeFamilyTaskError(c, err)
			return
		}
		c.Header("Cache-Control", "no-store")
		c.JSON(http.StatusOK, gin.H{"offer": offer, "next": next})
	}
}

func (h *runnersHandlers) familyTaskAction(store runnertaskstore.FamilyRunnerTasks, action string) gin.HandlerFunc {
	return func(c *gin.Context) {
		runner, ok := h.runnerSessionAuth(c)
		if !ok {
			return
		}
		generation, err := strconv.Atoi(c.GetHeader(domain.RunnerFamilyGenerationHeader))
		claim := runnertaskstore.FamilyClaim{
			FamilyOffer: runnertaskstore.FamilyOffer{RootID: c.GetHeader(domain.RunnerFamilyRootHeader), TaskID: c.Param("id"), Generation: generation},
			Operation:   c.GetHeader(domain.RunnerFamilyOperationHeader),
		}
		if err != nil || generation < 1 || claim.RootID == "" || claim.Operation == "" {
			c.Status(http.StatusBadRequest)
			return
		}
		ctx := c.Request.Context()
		c.Header("Cache-Control", "no-store")
		var reply any
		switch action {
		case "claim":
			var task domain.RunnerTask
			task, err = store.ClaimFamilyTask(ctx, runner, claim, runnerTaskLeaseTTL)
			if err == nil {
				reply = gin.H{"task": resolveRunnerTaskSandbox(task, runner.OS)}
			}
		case "start":
			err = store.StartFamilyTask(ctx, runner, claim)
		case "renew":
			var input struct {
				Previous time.Time `json:"previous"`
			}
			if !decodeLimit(c, &input, 1024) {
				return
			}
			var until time.Time
			until, err = store.RenewFamilyTask(ctx, runner, claim, input.Previous, runnerTaskLeaseTTL)
			reply = gin.H{"leaseUntil": until}
		case "control":
			var task domain.RunnerTask
			task, err = store.ControlFamilyTask(ctx, runner, claim)
			reply = gin.H{"leaseUntil": task.LeaseUntil, "desiredState": task.DesiredState, "status": task.Status}
		case "events":
			var input struct {
				Events []domain.RunnerTaskEvent `json:"events"`
			}
			if !decodeLimit(c, &input, 2<<20) {
				return
			}
			var accepted int
			accepted, err = store.AppendFamilyTaskEvents(ctx, runner, claim, input.Events)
			reply = gin.H{"accepted": accepted}
		case "complete":
			var input struct {
				Status   string                    `json:"status"`
				ExitCode *int                      `json:"exitCode"`
				Result   string                    `json:"result"`
				Error    string                    `json:"error"`
				Outputs  *domain.RunnerTaskOutputs `json:"outputs"`
			}
			if !decodeLimit(c, &input, 1<<20) {
				return
			}
			if message := validateRunnerTaskOutputs(input.Outputs); message != "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": message})
				return
			}
			err = store.CompleteFamilyTask(ctx, runner, claim, domain.RunnerTask{Status: input.Status, ExitCode: input.ExitCode,
				Result: input.Result, Error: input.Error, Outputs: input.Outputs})
		case "output":
			if c.Request.ContentLength > domain.MaxSOPArtifactBytes {
				writeFamilyTaskError(c, domain.ErrArtifactTooLarge)
				return
			}
			reply, err = store.UploadFamilyTaskOutput(ctx, runner, claim, c.Query("path"), c.Request.Body)
		}
		if err != nil {
			writeFamilyTaskError(c, err)
			return
		}
		if reply == nil {
			c.Status(http.StatusNoContent)
			return
		}
		c.JSON(http.StatusOK, reply)
	}
}

func writeFamilyTaskError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, runnertaskstore.ErrRunnerSessionChanged):
		writeInvalidRunnerSession(c)
	case errors.Is(err, runstore.ErrRunLeaseLost), errors.Is(err, runnertaskstore.ErrLeaseLost), errors.Is(err, runnertaskstore.ErrTaskConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "task lease lost"})
	case errors.Is(err, domain.ErrArtifactTooLarge):
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": domain.ErrArtifactTooLarge.Error()})
	case errors.Is(err, runnertaskstore.ErrCompletionPatchesUnsupported):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "could not confirm Runner task authority"})
	}
}
