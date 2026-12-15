// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
)

const nativeRunnerWorkspacePeerPath = "/internal/native-runner-workspace"
const nativeWorkspaceTransferIDBytes = 24

var (
	errNativeWorkspaceActor         = errors.New("actor no longer has project workspace access")
	errNativeWorkspaceRunnerSession = errors.New("Runner session does not have current project access")
)

type nativeWorkspacePeer struct {
	origin string
	token  string
}

func newNativeWorkspacePeer(origin, token string) (nativeWorkspacePeer, error) {
	base, err := runnerWorkspacePeerOrigin(origin)
	if err != nil {
		return nativeWorkspacePeer{}, err
	}
	token = strings.TrimSpace(token)
	if base != "" && token == "" {
		return nativeWorkspacePeer{}, errors.New("native Runner workspace peer requires AGENTFLOW_CONTROL_TOKEN")
	}
	return nativeWorkspacePeer{origin: base, token: token}, nil
}

// The receiver resolves the Runner, project, workspace layout and archive
// manifest from ScyllaDB. The peer can only forward the requested operation.
type nativeWorkspacePeerRequest struct {
	ActorID    int64  `json:"actorId"`
	RunID      string `json:"runId"`
	Operation  string `json:"operation"`
	LeaseID    string `json:"leaseId,omitempty"`
	Generation int64  `json:"generation,omitempty"`
	TransferID string `json:"transferId,omitempty"`
	Offset     int64  `json:"offset,omitempty"`
	Data       []byte `json:"data,omitempty"`
	Path       string `json:"path,omitempty"`
}

func (input nativeWorkspacePeerRequest) validate() (leaseID gocql.UUID, mode string, err error) {
	invalid := errors.New("invalid native workspace peer operation")
	if input.ActorID <= 0 || len(input.RunID) > 128 || !domain.SafeWorkspaceRelPath(input.RunID) || strings.Contains(input.RunID, "/") ||
		len(input.Path) > 4096 || strings.ContainsRune(input.Path, 0) {
		return leaseID, "", invalid
	}
	operation := input.Operation
	switch operation {
	case domain.RunnerWorkspaceOperationInfo, domain.RunnerWorkspaceOperationTree, domain.RunnerWorkspaceOperationFile:
		if input.LeaseID != "" || input.Generation != 0 || input.TransferID != "" || input.Offset != 0 || len(input.Data) != 0 ||
			input.Path == "" && operation == domain.RunnerWorkspaceOperationFile ||
			input.Path != "" && (operation == domain.RunnerWorkspaceOperationInfo || !domain.SafeWorkspaceRelPath(input.Path)) {
			return leaseID, "", invalid
		}
		return leaseID, "", nil
	case domain.RunnerWorkspaceOperationCheckpointExport, domain.RunnerWorkspaceOperationCheckpointRead:
		mode = scylladb.NativeWorkspaceCapture
	case domain.RunnerWorkspaceOperationCheckpointUpload, domain.RunnerWorkspaceOperationCheckpointAppend, domain.RunnerWorkspaceOperationCheckpointCommit:
		mode = scylladb.NativeWorkspaceRestore
	case domain.RunnerWorkspaceOperationCheckpointClose:
	default:
		return leaseID, "", invalid
	}
	leaseID, err = gocql.ParseUUID(input.LeaseID)
	if err != nil || leaseID == (gocql.UUID{}) || input.LeaseID != leaseID.String() || input.Generation <= 0 || input.Path != "" {
		return leaseID, "", invalid
	}
	startsTransfer := operation == domain.RunnerWorkspaceOperationCheckpointExport || operation == domain.RunnerWorkspaceOperationCheckpointUpload
	if startsTransfer {
		if input.TransferID != "" {
			return leaseID, "", invalid
		}
	} else {
		id, err := hex.DecodeString(input.TransferID)
		if err != nil || len(id) != nativeWorkspaceTransferIDBytes || input.TransferID != hex.EncodeToString(id) {
			return leaseID, "", invalid
		}
	}
	if operation == domain.RunnerWorkspaceOperationCheckpointRead || operation == domain.RunnerWorkspaceOperationCheckpointAppend {
		if input.Offset < 0 || input.Offset >= runtime.WorkspaceCheckpointArchiveMaxBytes {
			return leaseID, "", invalid
		}
	} else if input.Offset != 0 {
		return leaseID, "", invalid
	}
	if operation == domain.RunnerWorkspaceOperationCheckpointAppend {
		if len(input.Data) == 0 || len(input.Data) > runtime.WorkspaceCheckpointChunkBytes ||
			input.Offset+int64(len(input.Data)) > runtime.WorkspaceCheckpointArchiveMaxBytes {
			return leaseID, "", invalid
		}
	} else if len(input.Data) != 0 {
		return leaseID, "", invalid
	}
	return leaseID, mode, nil
}

func (peer nativeWorkspacePeer) forward(ctx context.Context, input nativeWorkspacePeerRequest) (domain.RunnerWorkspaceResponse, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return domain.RunnerWorkspaceResponse{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, peer.origin+nativeRunnerWorkspacePeerPath, bytes.NewReader(body))
	if err != nil {
		return domain.RunnerWorkspaceResponse{}, err
	}
	request.Header.Set(engine.ControlTokenHeader, peer.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := runnerWorkspaceRelayClient.Do(request)
	if err != nil {
		return domain.RunnerWorkspaceResponse{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return domain.RunnerWorkspaceResponse{}, fmt.Errorf("native workspace peer returned HTTP %d", response.StatusCode)
	}
	var workspace domain.RunnerWorkspaceResponse
	err = decodeNativeWorkspaceJSON(io.LimitReader(response.Body, runnerWorkspaceRelayLimit+1), &workspace)
	return workspace, err
}

func decodeNativeWorkspaceJSON(body io.Reader, value any) error {
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF {
		return errors.New("unexpected data after native workspace payload")
	}
	return nil
}

func (h nativeWorkspaceRoutes) relay(c *gin.Context) {
	if h.peer.token == "" || !constantTimeEqual(c.GetHeader(engine.ControlTokenHeader), h.peer.token) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	limit := int64(base64.StdEncoding.EncodedLen(runtime.WorkspaceCheckpointChunkBytes) + 8192)
	var input nativeWorkspacePeerRequest
	if err := decodeNativeWorkspaceJSON(http.MaxBytesReader(c.Writer, c.Request.Body, limit), &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid native workspace peer request"})
		return
	}
	leaseID, mode, err := input.validate()
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx := c.Request.Context()
	state, err := h.readState(ctx, input.RunID)
	if err != nil {
		respondNativeWorkspaceError(c, err)
		return
	}
	write := leaseID != (gocql.UUID{})
	verifyActor := func() error { return h.authorizeActor(input.ActorID, state.ProjectID, write) }
	if err := verifyActor(); err != nil {
		respondNativeWorkspaceError(c, err)
		return
	}
	request := domain.RunnerWorkspaceRequest{RunID: input.RunID, WorkspaceLayout: domain.RunnerWorkspaceLayoutShared, Operation: input.Operation, Path: input.Path}
	confirm := verifyActor
	if write {
		lease, projectID, err := h.commands.runs.ResolveNativeWorkspaceCheckpointLease(ctx, input.RunID, leaseID, input.Generation, mode)
		if err != nil {
			respondNativeWorkspaceError(c, err)
			return
		}
		if lease.RunnerID != state.RunnerID || projectID != state.ProjectID {
			respondNativeWorkspaceError(c, scylladb.ErrNativeWorkspaceCheckpointLeaseLost)
			return
		}
		request = nativeCheckpointRequest(input.RunID, input.Operation, lease,
			&domain.WorkspaceCheckpointTransfer{ID: input.TransferID, Offset: input.Offset, Data: input.Data})
		confirm = func() error {
			if err := verifyActor(); err != nil {
				return err
			}
			return h.commands.runs.AuthorizeNativeWorkspaceCheckpoint(ctx, input.RunID, lease)
		}
	} else if state.Status != "ready" {
		respondNativeWorkspaceError(c, scylladb.ErrNativeWorkspaceCheckpointConflict)
		return
	}
	response, err := h.requestSocket(ctx, state.RunnerID, state.ProjectID, request, confirm, nil)
	if errors.Is(err, errRunnerWorkspaceUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Runner control connection unavailable"})
		return
	}
	if err != nil {
		respondNativeWorkspaceError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

func (h nativeWorkspaceRoutes) authorizeActor(id int64, projectID string, write bool) error {
	if id <= 0 || projectID == "" {
		return errNativeWorkspaceActor
	}
	actor, found, err := h.accountStorage().Identity(id)
	if err != nil {
		return err
	}
	if !found || actor.ID != id {
		return errNativeWorkspaceActor
	}
	if domain.IsPlatformAdmin(actor) || repo.IsAllowlistedPlatformAdmin(actor.LoginName) {
		return nil
	}
	project, found, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		return err
	}
	if !found || !project.HasMember(id) || write && !project.HasWritableMember(id) {
		return errNativeWorkspaceActor
	}
	return nil
}

func (h nativeWorkspaceRoutes) peerFallback(actorID int64, request domain.RunnerWorkspaceRequest, lease *scylladb.NativeWorkspaceCheckpointLease) runnerWorkspaceForwarder {
	if h.peer.origin == "" {
		return nil
	}
	return func(ctx context.Context, _ string, _ domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		input := nativeWorkspacePeerRequest{ActorID: actorID, RunID: request.RunID, Operation: request.Operation, Path: request.Path}
		if lease != nil {
			input.LeaseID, input.Generation = lease.ID.String(), lease.Generation
		}
		if body := request.CheckpointTransfer; body != nil {
			input.TransferID, input.Offset, input.Data = body.ID, body.Offset, body.Data
		}
		return h.peer.forward(ctx, input)
	}
}
