package httpapi

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func (h *runnersHandlers) artifactTransferTask(c *gin.Context, runnerID string, onLeaseLost func() bool) (domain.RunnerTask, bool) {
	task, ok := h.taskStore.RunnerTask(c.Param("id"))
	if !ok || !task.HasLiveLease(runnerID, runnerTaskAttempt(c), time.Now().UTC()) {
		if onLeaseLost == nil || !onLeaseLost() {
			c.JSON(http.StatusConflict, gin.H{"error": "task lease lost"})
		}
		return domain.RunnerTask{}, false
	}
	if task.RunID == "" || task.Invocation == nil || !task.Invocation.ArtifactTransfer {
		c.JSON(http.StatusBadRequest, gin.H{"error": "file transfer is not enabled for this task"})
		return domain.RunnerTask{}, false
	}
	return task, true
}

func (h *runnersHandlers) runnerTaskOutputFile(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	task, ok := h.artifactTransferTask(c, runner.ID, nil)
	if !ok {
		return
	}
	path := c.Query("path")
	if !domain.SafeWorkspaceRelPath(path) || !slices.Contains(task.Invocation.OutputFiles, path) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "file is not an output of this task"})
		return
	}
	if h.fixedExecution && task.Action == domain.RunnerTaskActionContinueAgent {
		authority, ok := h.taskStore.(interface {
			AuthorizeNativeAgentOutput(context.Context, string, string, int) error
		})
		if !ok {
			runnerTaskCompletionError(c, runnertaskstore.ErrLeaseLost)
			return
		}
		if err := authority.AuthorizeNativeAgentOutput(c.Request.Context(), task.ID, runner.ID, task.Attempt); err != nil {
			runnerTaskCompletionError(c, err)
			return
		}
	}
	if c.Request.ContentLength > domain.MaxSOPArtifactBytes {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": domain.ErrArtifactTooLarge.Error()})
		return
	}
	blob, err := h.artifactStorage().SaveArtifactBlob(c.Request.Context(), task.RunID, domain.RunnerOutputBlobID(task.ID, path, task.Attempt), c.Request.Body)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, domain.ErrArtifactTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, blob)
}

func (h *runnersHandlers) runnerTaskInputFile(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	task, ok := h.artifactTransferTask(c, runner.ID, nil)
	if !ok {
		return
	}
	path := c.Query("path")
	for _, input := range task.Invocation.Inputs {
		if input.Path != path || input.ArtifactID == "" {
			continue
		}
		art, body, err := h.artifactStorage().OpenArtifactContent(c.Request.Context(), task.RunID, input.ArtifactID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "read task input artifact: " + err.Error()})
			return
		}
		defer body.Close()
		c.DataFromReader(http.StatusOK, art.Size, "application/octet-stream", body, nil)
		return
	}
	c.JSON(http.StatusNotFound, gin.H{"error": "file is not an input of this task"})
}

func (h *runnersHandlers) validateRunnerOutputTransfer(c *gin.Context, runnerID string, outputs *domain.RunnerTaskOutputs, onLeaseLost func() bool) bool {
	task, ok := h.artifactTransferTask(c, runnerID, onLeaseLost)
	if !ok {
		return false
	}
	for path := range outputs.FileErrors {
		if !slices.Contains(task.Invocation.OutputFiles, path) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid output file error path"})
			return false
		}
	}
	for path, claimed := range outputs.FileBlobs {
		id := domain.RunnerOutputBlobID(task.ID, path, task.Attempt)
		if !domain.SafeWorkspaceRelPath(path) || !slices.Contains(task.Invocation.OutputFiles, path) || claimed.ID != id {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid uploaded output file reference"})
			return false
		}
		stored, err := h.artifactStorage().ArtifactBlob(c.Request.Context(), task.RunID, id)
		if err != nil && !errors.Is(err, runstore.ErrArtifactNotFound) {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "verify uploaded output file: " + err.Error()})
			return false
		}
		if err != nil || stored != claimed {
			c.JSON(http.StatusBadRequest, gin.H{"error": "uploaded output file does not match its stored reference"})
			return false
		}
	}
	return true
}
