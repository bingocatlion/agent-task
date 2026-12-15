// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

// Native workspace operations use the project access guard installed on the
// fixed server. Only the original Runner's authenticated socket can transfer
// bytes. Archive metadata is read independently of the socket owner.
type nativeWorkspaceRoutes struct {
	*deps
	ctx      context.Context
	commands *scyllaFixedRunCommands
	controls *runnerControlHub
	sessions nativeWorkspaceRunnerSessions
	peer     nativeWorkspacePeer
}

type nativeWorkspaceRunnerSessions interface {
	CheckRunnerWorkspaceSession(ctx context.Context, runnerID, hash, projectID string) (bool, error)
}

func (h nativeWorkspaceRoutes) register(g *gin.Engine) {
	g.GET("/api/runs/:id/workspace/checkpoint", h.status)
	g.POST("/api/runs/:id/workspace/checkpoint", h.change(scylladb.NativeWorkspaceCapture))
	g.GET("/api/runs/:id/workspace/restore", h.status)
	g.POST("/api/runs/:id/workspace/restore", h.change(scylladb.NativeWorkspaceRestore))
	g.GET("/api/runs/:id/workspace", h.browse(domain.RunnerWorkspaceOperationInfo))
	g.GET("/api/runs/:id/workspace/tree", h.browse(domain.RunnerWorkspaceOperationTree))
	g.GET("/api/runs/:id/workspace/file", h.browse(domain.RunnerWorkspaceOperationFile))
	if h.peer.token != "" {
		g.POST(nativeRunnerWorkspacePeerPath, h.relay)
	}
}

func (h nativeWorkspaceRoutes) status(c *gin.Context) {
	state, err := h.readState(c.Request.Context(), c.Param("id"))
	if err != nil {
		respondNativeWorkspaceError(c, err)
		return
	}
	c.JSON(http.StatusOK, state)
}

func (h nativeWorkspaceRoutes) readState(ctx context.Context, id string) (scylladb.NativeWorkspaceCheckpoint, error) {
	state, found, err := h.commands.runs.ReadNativeWorkspaceCheckpoint(ctx, id)
	if err == nil && !found {
		err = runstore.ErrRunDispatchNotFound
	}
	return state, err
}

func (h nativeWorkspaceRoutes) change(operation string) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		actor, ok := h.requestUser(c.Request, true)
		if !ok || actor.ID <= 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
			return
		}
		id := c.Param("id")
		state, err := h.readState(ctx, id)
		if err != nil {
			respondNativeWorkspaceError(c, err)
			return
		}
		if operation == scylladb.NativeWorkspaceCapture && state.Archive != nil {
			c.JSON(http.StatusOK, state)
			return
		}
		if operation == scylladb.NativeWorkspaceRestore && state.Status == "ready" {
			c.JSON(http.StatusOK, gin.H{"restored": true, "workspaceRestore": state})
			return
		}
		lease, err := h.commands.runs.BeginNativeWorkspaceCheckpoint(ctx, id, operation, h.commands.tasks)
		if err != nil {
			respondNativeWorkspaceError(c, err)
			return
		}
		if operation == scylladb.NativeWorkspaceRestore && strings.Contains(c.GetHeader("Prefer"), "respond-async") {
			go func() {
				_, _, finishErr := h.runTransfer(h.ctx, actor.ID, id, state.ProjectID, lease)
				if finishErr != nil {
					slog.Warn("native workspace restore receipt was not committed", "run", id, "error", finishErr)
				}
			}()
			c.Header("Preference-Applied", "respond-async")
			c.Header("Retry-After", "1")
			c.JSON(http.StatusAccepted, gin.H{"workspaceRestore": domain.WorkspaceRestoreStatus{Status: "restoring"}, "retryAfterMs": 1000})
			return
		}
		state, operationErr, finishErr := h.runTransfer(ctx, actor.ID, id, state.ProjectID, lease)
		if finishErr != nil {
			respondNativeWorkspaceError(c, finishErr)
			return
		}
		if operationErr != nil {
			c.JSON(http.StatusConflict, gin.H{"error": operationErr.Error(), "workspaceCheckpoint": state})
			return
		}
		if operation == scylladb.NativeWorkspaceRestore {
			c.JSON(http.StatusOK, gin.H{"restored": true, "workspaceRestore": state})
			return
		}
		c.JSON(http.StatusOK, state)
	}
}

func (h nativeWorkspaceRoutes) runTransfer(ctx context.Context, actorID int64, id, projectID string, lease scylladb.NativeWorkspaceCheckpointLease) (scylladb.NativeWorkspaceCheckpoint, error, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	transfer := nativeCheckpointTransfer{routes: h, actorID: actorID, runID: id, projectID: projectID, lease: lease, renewed: time.Now()}
	var archive *scylladb.NativeWorkspaceCheckpointArchive
	var err, operationErr error
	if lease.Operation == scylladb.NativeWorkspaceCapture {
		archive, err = transfer.capture(ctx)
	} else {
		err = transfer.restore(ctx)
		if err == nil {
			archive = lease.Archive
		}
	}
	if err != nil {
		slog.Warn("native workspace transfer failed", "run", id, "operation", lease.Operation, "error", err)
		operationErr = errors.New("执行机器工作区传输未完成，请重试")
	}
	finish, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer stop()
	state, finishErr := h.commands.runs.FinishNativeWorkspaceCheckpoint(finish, id, transfer.lease, archive, operationErr)
	return state, operationErr, finishErr
}

func respondNativeWorkspaceError(c *gin.Context, err error) {
	status, code, message := http.StatusInternalServerError, "workspace_checkpoint_unavailable", "工作区检查点服务暂不可用"
	switch {
	case errors.Is(err, errNativeWorkspaceActor):
		status, code, message = http.StatusForbidden, "workspace_access_denied", "没有当前项目的工作区权限"
	case errors.Is(err, errNativeWorkspaceRunnerSession):
		status, code, message = http.StatusConflict, "workspace_runner_access_denied", "执行机器当前没有项目工作区权限"
	case errors.Is(err, runstore.ErrRunDispatchNotFound):
		status, code, message = http.StatusNotFound, "run_not_found", "运行不存在"
	case errors.Is(err, scylladb.ErrNativeWorkspaceCheckpointInUse):
		c.Header("Retry-After", "1")
		status, code, message = http.StatusConflict, domain.WorkspaceErrorBusy, "工作区正在保存或恢复，请稍后重试"
	case errors.Is(err, scylladb.ErrNativeWorkspaceCheckpointLeaseLost):
		status, code, message = http.StatusConflict, "workspace_lease_lost", "工作区操作租约已变更，请重试"
	case errors.Is(err, scylladb.ErrNativeWorkspaceCheckpointConflict):
		status, code, message = http.StatusConflict, "workspace_checkpoint_conflict", "当前运行阶段无法执行此工作区操作"
	default:
		slog.Error("native workspace checkpoint request failed", "run", c.Param("id"), "error", err)
	}
	c.JSON(status, gin.H{"error": message, "code": code})
}

func (h nativeWorkspaceRoutes) browse(operation string) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 12*time.Second)
		defer cancel()
		actor, ok := h.requestUser(c.Request, true)
		if !ok || actor.ID <= 0 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
			return
		}
		id := c.Param("id")
		state, err := h.readState(ctx, id)
		if err != nil {
			respondNativeWorkspaceError(c, err)
			return
		}
		if state.Status != "ready" {
			if operation == domain.RunnerWorkspaceOperationInfo {
				c.JSON(http.StatusOK, gin.H{"available": false, "readOnly": true, "restorable": state.Restorable, "checkpointSavedAt": state.SavedAt, "restore": state})
				return
			}
			c.JSON(http.StatusConflict, gin.H{"error": "工作区尚未恢复"})
			return
		}
		request := domain.RunnerWorkspaceRequest{
			RunID: id, WorkspaceLayout: domain.RunnerWorkspaceLayoutShared, Operation: operation, Path: c.Query("path"),
		}
		response, err := h.requestSocket(ctx, state.RunnerID, state.ProjectID, request,
			func() error { return h.authorizeActor(actor.ID, state.ProjectID, false) }, h.peerFallback(actor.ID, request, nil))
		if err != nil {
			c.JSON(http.StatusConflict, gin.H{"error": "无法连接拥有此工作区的执行机器"})
			return
		}
		if response.Error != "" || response.Status >= 400 {
			c.JSON(runnerWorkspaceErrorStatus(response.Status), gin.H{"error": "执行机器无法读取工作区路径"})
			return
		}
		if operation == domain.RunnerWorkspaceOperationInfo {
			var payload map[string]any
			if json.Unmarshal(response.Payload, &payload) != nil || payload == nil {
				c.JSON(http.StatusBadGateway, gin.H{"error": "执行机器返回了无效的工作区信息"})
				return
			}
			payload["readOnly"] = true
			payload["checkpointSavedAt"] = state.SavedAt
			c.JSON(http.StatusOK, payload)
			return
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", response.Payload)
	}
}

func (h nativeWorkspaceRoutes) requestSocket(ctx context.Context, runnerID, projectID string, req domain.RunnerWorkspaceRequest,
	authorize func() error, fallback runnerWorkspaceForwarder,
) (domain.RunnerWorkspaceResponse, error) {
	return h.controls.requestWithFallback(ctx, runnerID, req, false, false,
		func(conn *runnerControlConn, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceRequest, error) {
			valid, err := h.sessions.CheckRunnerWorkspaceSession(ctx, runnerID, conn.sessionHash, projectID)
			if err != nil {
				return request, err
			}
			if !valid {
				return request, errNativeWorkspaceRunnerSession
			}
			return request, authorize()
		}, fallback)
}

type nativeCheckpointTransfer struct {
	routes    nativeWorkspaceRoutes
	actorID   int64
	runID     string
	projectID string
	lease     scylladb.NativeWorkspaceCheckpointLease
	renewed   time.Time
}

func (t *nativeCheckpointTransfer) request(ctx context.Context, operation string, payload *domain.WorkspaceCheckpointTransfer) (domain.RunnerWorkspaceResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if operation != domain.RunnerWorkspaceOperationCheckpointClose && time.Since(t.renewed) >= 10*time.Second {
		renewed, err := t.routes.commands.runs.RenewNativeWorkspaceCheckpoint(ctx, t.runID, t.lease)
		if err != nil {
			return domain.RunnerWorkspaceResponse{}, err
		}
		t.lease, t.renewed = renewed, time.Now()
	}
	request := nativeCheckpointRequest(t.runID, operation, t.lease, payload)
	response, err := t.routes.requestSocket(ctx, t.lease.RunnerID, t.projectID, request, func() error {
		if err := t.routes.authorizeActor(t.actorID, t.projectID, true); err != nil {
			return err
		}
		return t.routes.commands.runs.AuthorizeNativeWorkspaceCheckpoint(ctx, t.runID, t.lease)
	}, t.routes.peerFallback(t.actorID, request, &t.lease))
	if err != nil {
		return response, err
	}
	if response.Status != http.StatusOK || response.Error != "" {
		return response, fmt.Errorf("Runner rejected %s (HTTP %d)", operation, response.Status)
	}
	return response, nil
}

func nativeCheckpointRequest(runID, operation string, lease scylladb.NativeWorkspaceCheckpointLease, data *domain.WorkspaceCheckpointTransfer) domain.RunnerWorkspaceRequest {
	request := domain.RunnerWorkspaceRequest{RunID: runID, WorkspaceLayout: domain.RunnerWorkspaceLayoutShared, Operation: operation,
		NativeCheckpointScope: lease.TransferScope(runID), CheckpointTransfer: data}
	switch operation {
	case domain.RunnerWorkspaceOperationCheckpointExport:
		request.BoundCheckpointIdentity, request.CheckpointTransfer = lease.WorkspaceIdentity, nil
	case domain.RunnerWorkspaceOperationCheckpointUpload:
		archive := lease.Archive
		request.CheckpointTransfer = &domain.WorkspaceCheckpointTransfer{Size: archive.Size, SHA256: archive.SHA256, NativeArchiveID: strings.ReplaceAll(archive.ID.String(), "-", "")}
	}
	return request
}

func (t *nativeCheckpointTransfer) chunk(ctx context.Context, operation string, payload *domain.WorkspaceCheckpointTransfer) (domain.WorkspaceCheckpointTransfer, error) {
	response, err := t.request(ctx, operation, payload)
	var result domain.WorkspaceCheckpointTransfer
	if err == nil {
		err = json.Unmarshal(response.Payload, &result)
		if err == nil && result.NativeCheckpointScope != t.lease.TransferScope(t.runID) {
			err = errors.New("Runner did not confirm the current native checkpoint lease")
		}
	}
	return result, err
}

func (t *nativeCheckpointTransfer) close(ctx context.Context, id string) {
	if id != "" {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, _ = t.request(cleanup, domain.RunnerWorkspaceOperationCheckpointClose, &domain.WorkspaceCheckpointTransfer{ID: id})
	}
}

func (t *nativeCheckpointTransfer) capture(ctx context.Context) (*scylladb.NativeWorkspaceCheckpointArchive, error) {
	manifest, err := t.chunk(ctx, domain.RunnerWorkspaceOperationCheckpointExport, nil)
	if err != nil {
		return nil, err
	}
	defer t.close(ctx, manifest.ID)
	if manifest.ID == "" || manifest.Size <= 0 || manifest.Size > runtime.WorkspaceCheckpointArchiveMaxBytes ||
		manifest.WorkspaceIdentity != t.lease.WorkspaceIdentity || !domain.ValidRunnerWorkspaceIdentity(manifest.SHA256) {
		return nil, errors.New("Runner did not prove the original workspace checkpoint")
	}
	archive := scylladb.NativeWorkspaceCheckpointArchive{ID: t.lease.ID, Size: manifest.Size, SHA256: manifest.SHA256}
	reader := &nativeCheckpointReader{ctx: ctx, transfer: t, manifest: manifest}
	if err := t.routes.commands.checkpoints.StageCheckpointArchive(ctx, t.runID, archive, reader); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, discardErr := t.routes.commands.checkpoints.DiscardUnfinishedCheckpointArchive(cleanup, t.runID, archive); discardErr != nil {
			slog.Warn("native checkpoint incomplete archive cleanup failed", "run", t.runID, "error", discardErr)
		}
		return nil, err
	}
	return &archive, nil
}

type nativeCheckpointReader struct {
	ctx      context.Context
	transfer *nativeCheckpointTransfer
	manifest domain.WorkspaceCheckpointTransfer
	offset   int64
	pending  []byte
}

func (r *nativeCheckpointReader) Read(dst []byte) (int, error) {
	if len(r.pending) == 0 {
		if r.offset == r.manifest.Size {
			return 0, io.EOF
		}
		chunk, err := r.transfer.chunk(r.ctx, domain.RunnerWorkspaceOperationCheckpointRead,
			&domain.WorkspaceCheckpointTransfer{ID: r.manifest.ID, Offset: r.offset})
		if err != nil {
			return 0, err
		}
		if chunk.ID != r.manifest.ID || chunk.Offset != r.offset || int64(len(chunk.Data)) != min(int64(runtime.WorkspaceCheckpointChunkBytes), r.manifest.Size-r.offset) {
			return 0, errors.New("invalid Runner checkpoint chunk")
		}
		r.offset += int64(len(chunk.Data))
		r.pending = chunk.Data
	}
	n := copy(dst, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (t *nativeCheckpointTransfer) restore(ctx context.Context) error {
	archive := t.lease.Archive
	if archive == nil {
		return errors.New("restore lease does not bind an archive")
	}
	source, err := t.routes.commands.checkpoints.OpenCheckpointArchive(ctx, t.runID, *archive)
	if err != nil {
		return err
	}
	defer source.Close()
	archiveID := strings.ReplaceAll(archive.ID.String(), "-", "")
	upload, err := t.chunk(ctx, domain.RunnerWorkspaceOperationCheckpointUpload,
		&domain.WorkspaceCheckpointTransfer{Size: archive.Size, SHA256: archive.SHA256, NativeArchiveID: archiveID})
	if err != nil {
		return err
	}
	defer t.close(ctx, upload.ID)
	if upload.ID == "" || upload.Size != archive.Size || upload.SHA256 != archive.SHA256 || upload.NativeArchiveID != archiveID {
		return errors.New("Runner did not bind the checkpoint upload")
	}
	buffer := make([]byte, runtime.WorkspaceCheckpointChunkBytes)
	for offset := int64(0); offset < archive.Size; {
		n, err := io.ReadFull(source, buffer[:min(int64(len(buffer)), archive.Size-offset)])
		if err != nil {
			return err
		}
		ack, err := t.chunk(ctx, domain.RunnerWorkspaceOperationCheckpointAppend,
			&domain.WorkspaceCheckpointTransfer{ID: upload.ID, Offset: offset, Data: buffer[:n]})
		if err != nil {
			return err
		}
		offset += int64(n)
		if ack.ID != upload.ID || ack.Offset != offset {
			return errors.New("invalid Runner checkpoint append receipt")
		}
	}
	var final [1]byte
	if n, err := source.Read(final[:]); n != 0 || err != io.EOF {
		return fmt.Errorf("checkpoint archive did not verify to its declared end (read %d bytes, error %v)", n, err)
	}
	response, err := t.request(ctx, domain.RunnerWorkspaceOperationCheckpointCommit, &domain.WorkspaceCheckpointTransfer{ID: upload.ID})
	if err != nil {
		return err
	}
	var receipt struct{ Restored bool }
	if json.Unmarshal(response.Payload, &receipt) != nil || !receipt.Restored {
		return errors.New("Runner did not confirm the restored workspace")
	}
	return nil
}
