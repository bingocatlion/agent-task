package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/gitwork"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	runnerWSPingInterval = 30 * time.Second
	runnerWSWriteTimeout = 10 * time.Second
)

// runnerWSReadTimeout outlives two ping periods. Without a read deadline a
// half-open socket (dropped by a middlebox without a FIN) stays registered:
// workspace requests are written into it and wait out their own timeout, and
// the runner looks online until the kernel gives up. Every pong and message
// extends it, so a live but idle runner is never cut off.
var runnerWSReadTimeout = 75 * time.Second

// Reconnect tolerance for transient workspace RPCs. A runner reconnects about
// one second after its socket drops (process handover, network blip), so a
// short wait turns that gap into latency instead of a failed tool call.
var (
	runnerReconnectWait  = 5 * time.Second
	runnerReconnectGrace = 15 * time.Second
	runnerStartupGrace   = 30 * time.Second
	// runnerHandoverDrain bounds how long a handed-over process keeps runner
	// sockets open for requests already running on them.
	runnerHandoverDrain = 10 * time.Second
)

type runnerControlMessage struct {
	ToolRequest        *domain.RunnerToolRequest           `json:"toolRequest,omitempty"`
	ToolResponse       *domain.RunnerToolResponse          `json:"toolResponse,omitempty"`
	Type               string                              `json:"type"`
	TaskID             string                              `json:"taskId,omitempty"`
	DesiredState       string                              `json:"desiredState,omitempty"`
	ActiveTaskIDs      []string                            `json:"activeTaskIds,omitempty"`
	RequestID          string                              `json:"requestId,omitempty"`
	WorkspaceRequest   *domain.RunnerWorkspaceRequest      `json:"workspaceRequest,omitempty"`
	WorkspaceResponse  *domain.RunnerWorkspaceResponse     `json:"workspaceResponse,omitempty"`
	ObserveImageBuild  bool                                `json:"observeImageBuild,omitempty"`
	ImageBuildProgress *domain.WorkspaceImageBuildProgress `json:"imageBuildProgress,omitempty"`
}

type runnerWorkspaceForwarder func(context.Context, string, domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error)
type runnerWorkspaceAuthorization func(*runnerControlConn, domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceRequest, error)

func (h *runnersHandlers) currentRunnerControlBinding(expected domain.Runner, allowed func(domain.Runner) bool) bool {
	current, found := h.runnerRegistry().Runner(expected.ID)
	return found && current.OwnerUserID == expected.OwnerUserID && current.SessionTokenHash == expected.SessionTokenHash && allowed(current)
}

func (h *runnersHandlers) authorizeRunnerControlBinding(expected domain.Runner, allowed func(domain.Runner) bool) runnerWorkspaceAuthorization {
	return func(conn *runnerControlConn, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceRequest, error) {
		if conn.ownerUserID != expected.OwnerUserID || conn.sessionHash != expected.SessionTokenHash ||
			!h.currentRunnerControlBinding(expected, allowed) {
			return domain.RunnerWorkspaceRequest{}, runnerstore.ErrShareForbidden
		}
		return request, nil
	}
}

type runnerControlHub struct {
	mu      sync.Mutex
	conns   map[string]*runnerControlConn
	pending map[string]runnerWorkspaceWaiter
	nextID  uint64
	// registered is closed and replaced whenever a runner (re)connects.
	registered chan struct{}
	// dropped records when each runner's socket last went away.
	dropped   map[string]time.Time
	startedAt time.Time
	// successor reaches runners through the process that took over the public
	// listener; it is only used once handedOver is set.
	successor  runnerWorkspaceForwarder
	peer       runnerWorkspaceForwarder
	handedOver atomic.Bool

	reconnectWait  time.Duration
	reconnectGrace time.Duration
	startupGrace   time.Duration
	handoverDrain  time.Duration
	sshHostLookup  gitwork.SSHKnownHostsLookup
}

type runnerWorkspaceWaiter struct {
	conn          *runnerControlConn
	result        chan domain.RunnerWorkspaceResponse
	imageProgress func(domain.WorkspaceImageBuildProgress)
}

type runnerControlConn struct {
	runnerID                    string
	sessionHash                 string
	ownerUserID                 int64
	supportsSSHHostKeyProbe     bool
	supportsDockerSandboxLimits bool
	supportsPrivilegedSandbox   bool
	ws                          *websocket.Conn
	send                        chan runnerControlMessage
	done                        chan struct{}
	once                        sync.Once
}

func newRunnerControlHub() *runnerControlHub {
	return &runnerControlHub{
		conns:          map[string]*runnerControlConn{},
		pending:        map[string]runnerWorkspaceWaiter{},
		registered:     make(chan struct{}),
		dropped:        map[string]time.Time{},
		startedAt:      time.Now(),
		reconnectWait:  runnerReconnectWait,
		reconnectGrace: runnerReconnectGrace,
		startupGrace:   runnerStartupGrace,
		handoverDrain:  runnerHandoverDrain,
	}
}

var errRunnerWorkspaceUnavailable = errors.New("runner workspace unavailable")
var errRunnerWorkspacePeerScope = errors.New("runner workspace peer scope changed")

// requestWorkspace performs a transient RPC over the runner's outbound
// control socket. Neither the request nor file contents touch the durable task
// queue. A request that has not left this process yet survives a socket swap:
// it waits briefly for the runner to reconnect, or, after a listener handover,
// is relayed through the successor process that the runner reconnects to. A
// request already handed to the socket is never replayed, so writes and
// commands cannot run twice.
func (h *runnerControlHub) requestWorkspace(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
	return h.request(ctx, runnerID, request, true, false, nil)
}

// requestRelayed serves a request a handed-over predecessor relayed here. It
// never relays again (no loops) and always tolerates a reconnect gap, because
// the predecessor has just dropped the runner's socket.
func (h *runnerControlHub) requestRelayed(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
	return h.request(ctx, runnerID, request, false, true, nil)
}

func (h *runnerControlHub) request(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest, mayRelay, expectReconnect bool, authorize runnerWorkspaceAuthorization) (domain.RunnerWorkspaceResponse, error) {
	return h.requestWithFallback(ctx, runnerID, request, mayRelay, expectReconnect, authorize, nil)
}

func (h *runnerControlHub) requestWithFallback(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest, mayRelay, expectReconnect bool, authorize runnerWorkspaceAuthorization, fallback runnerWorkspaceForwarder) (domain.RunnerWorkspaceResponse, error) {
	if runnerID == "" {
		return domain.RunnerWorkspaceResponse{}, errRunnerWorkspaceUnavailable
	}
	var waitUntil time.Time
	for attempt := 0; attempt < 4; attempt++ {
		conn, relay, err := h.connFor(ctx, runnerID, mayRelay, expectReconnect, &waitUntil, fallback)
		if relay != nil {
			return relay(ctx, runnerID, request)
		}
		if err != nil {
			return domain.RunnerWorkspaceResponse{}, err
		}
		bound := request
		if authorize != nil {
			bound, err = authorize(conn, request)
			if err != nil {
				return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: %w", errRunnerWorkspacePeerScope, err)
			}
		}
		response, sent, err := h.send(ctx, conn, bound)
		if sent || !errors.Is(err, errRunnerWorkspaceUnavailable) {
			return response, err
		}
		// The socket closed before the request left: look up its replacement.
		expectReconnect = true
	}
	return domain.RunnerWorkspaceResponse{}, errRunnerWorkspaceUnavailable
}

// connFor returns a live socket for runnerID, a relay to the successor, or
// errRunnerWorkspaceUnavailable once no reconnect is expected in time.
func (h *runnerControlHub) connFor(ctx context.Context, runnerID string, mayRelay, expectReconnect bool, waitUntil *time.Time, fallback runnerWorkspaceForwarder) (*runnerControlConn, runnerWorkspaceForwarder, error) {
	for {
		h.mu.Lock()
		// After a handover new requests go to the successor even while the
		// old socket drains the requests already running on it.
		if mayRelay && h.handedOver.Load() && h.successor != nil {
			h.mu.Unlock()
			return nil, h.successor, nil
		}
		conn := h.conns[runnerID]
		if conn != nil && !conn.closed() {
			h.mu.Unlock()
			return conn, nil, nil
		}
		if fallback != nil {
			h.mu.Unlock()
			return nil, fallback, nil
		}
		if mayRelay && h.peer != nil {
			h.mu.Unlock()
			return nil, h.peer, nil
		}
		now := time.Now()
		if waitUntil.IsZero() {
			if !expectReconnect && !h.reconnectExpectedLocked(runnerID, now) {
				h.mu.Unlock()
				return nil, nil, errRunnerWorkspaceUnavailable
			}
			wait := h.reconnectWait
			if !mayRelay || now.Sub(h.startedAt) < h.startupGrace {
				// Right after a handover the predecessor may still be draining
				// the runner's old socket before the runner moves here.
				wait += h.handoverDrain
			}
			*waitUntil = now.Add(wait)
		}
		remaining := waitUntil.Sub(now)
		registered := h.registered
		h.mu.Unlock()
		if remaining <= 0 {
			return nil, nil, errRunnerWorkspaceUnavailable
		}
		timer := time.NewTimer(remaining)
		select {
		case <-registered:
			timer.Stop()
		case <-timer.C:
			return nil, nil, errRunnerWorkspaceUnavailable
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, fmt.Errorf("%w: %w", errRunnerWorkspaceUnavailable, ctx.Err())
		}
	}
}

func (h *runnerControlHub) reconnectExpectedLocked(runnerID string, now time.Time) bool {
	if now.Sub(h.startedAt) < h.startupGrace {
		return true
	}
	dropped, ok := h.dropped[runnerID]
	return ok && now.Sub(dropped) < h.reconnectGrace
}

// Resolve pins on the platform serving the socket, including requests relayed
// by a predecessor during handover.
func runnerWorkspaceSSHKnownHosts(ctx context.Context, request domain.RunnerWorkspaceRequest) *domain.GitSSHKnownHosts {
	var preparationKeys, conversationKeys map[string]string
	if request.PreparationInvocation != nil {
		preparationKeys = request.PreparationInvocation.GitSSHKeys
	}
	if request.Operation == domain.RunnerWorkspaceOperationConversationCLI {
		// Only starts need pins. Skip decoding asset transfers and stdin data.
		var conversation struct {
			Operation string                       `json:"operation"`
			Command   *runtime.ConversationCommand `json:"command"`
		}
		if json.Unmarshal(request.Conversation, &conversation) == nil && conversation.Operation == "start" && conversation.Command != nil {
			conversationKeys = conversation.Command.Credentials.GitSSHHostKeys
		}
	}
	return gitwork.SSHKnownHostsForKeys(ctx, preparationKeys, request.TerminalGitSSHKeys, conversationKeys)
}

// send delivers one request; sent reports whether it reached the socket's
// queue, after which it must not be retried elsewhere.
func (h *runnerControlHub) send(ctx context.Context, conn *runnerControlConn, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, bool, error) {
	if request.Sandbox != nil && request.Sandbox.Profile.Privileged && !conn.supportsPrivilegedSandbox {
		return domain.RunnerWorkspaceResponse{
			Status: http.StatusConflict, Code: domain.WorkspaceErrorConversationSetup, Error: domain.RunnerPrivilegedSandboxUpgradeMessage,
		}, false, nil
	}
	if request.Sandbox != nil && request.Sandbox.Profile.HasCPUMemoryLimits() && !conn.supportsDockerSandboxLimits {
		return domain.RunnerWorkspaceResponse{
			Status: http.StatusConflict, Code: domain.WorkspaceErrorConversationSetup, Error: domain.RunnerDockerSandboxLimitsUpgradeMessage,
		}, false, nil
	}
	if request.Operation == domain.RunnerWorkspaceOperationSSHHostKeyProbe {
		// Runner IDs can be rebound before an old connection disconnects.
		if request.SSHHostKeyOwnerID <= 0 || request.SSHHostKeyOwnerID != conn.ownerUserID {
			return domain.RunnerWorkspaceResponse{
				Status: http.StatusConflict, Error: "执行机器绑定已变更，请刷新后重试",
			}, false, nil
		}
		if !conn.supportsSSHHostKeyProbe {
			return domain.RunnerWorkspaceResponse{
				Status: http.StatusConflict, Error: "该执行机器暂不支持读取 SSH 主机公钥，请升级 Runner 或手动录入",
			}, false, nil
		}
		request.SSHHostKeyOwnerID = 0
	}
	// Older runners ignore the optional workspace field when decoding JSON.
	request.GitSSHKnownHosts = runnerWorkspaceSSHKnownHosts(gitwork.WithSSHKnownHostsLookup(ctx, h.sshHostLookup), request)
	// Checkpoint leases are control-plane credentials; the Runner needs only
	// the authorized operation and transfer ID.
	request.CheckpointLease = ""
	observeImageBuild := runtime.DockerBuildProgressObserver(ctx)
	h.mu.Lock()
	h.nextID++
	requestID := fmt.Sprintf("workspace-%d", h.nextID)
	result := make(chan domain.RunnerWorkspaceResponse, 1)
	h.pending[requestID] = runnerWorkspaceWaiter{conn: conn, result: result, imageProgress: observeImageBuild}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.pending, requestID)
		h.mu.Unlock()
	}()

	select {
	case <-conn.done:
		return domain.RunnerWorkspaceResponse{}, false, errRunnerWorkspaceUnavailable
	default:
	}
	select {
	case conn.send <- runnerControlMessage{Type: "workspace.request", RequestID: requestID, WorkspaceRequest: &request, ObserveImageBuild: observeImageBuild != nil}:
	case <-conn.done:
		return domain.RunnerWorkspaceResponse{}, false, errRunnerWorkspaceUnavailable
	case <-ctx.Done():
		return domain.RunnerWorkspaceResponse{}, false, ctx.Err()
	}
	select {
	case response := <-result:
		return response, true, nil
	case <-conn.done:
		return domain.RunnerWorkspaceResponse{}, true, errRunnerWorkspaceUnavailable
	case <-ctx.Done():
		// Checkpoints and preparation hold the runner's workspace fence.
		// End the remote work too so the next turn can use the workspace.
		if domain.IsCancelableRunnerWorkspaceOperation(request.Operation) {
			message := runnerControlMessage{Type: "workspace.cancel", RequestID: requestID}
			select {
			case conn.send <- message:
			case <-conn.done:
			default:
				// Keep the cancellation queued behind its request even when
				// the socket is busy. Disconnect also cancels the runner work.
				go func() {
					select {
					case conn.send <- message:
					case <-conn.done:
					}
				}()
			}
		}
		return domain.RunnerWorkspaceResponse{}, true, ctx.Err()
	}
}

func (h *runnerControlHub) reportImageBuild(conn *runnerControlConn, requestID string, progress domain.WorkspaceImageBuildProgress) {
	h.mu.Lock()
	waiter, ok := h.pending[requestID]
	h.mu.Unlock()
	if ok && waiter.conn == conn && waiter.imageProgress != nil {
		waiter.imageProgress(progress)
	}
}

func (h *runnerControlHub) resolveWorkspace(conn *runnerControlConn, requestID string, response domain.RunnerWorkspaceResponse) {
	h.mu.Lock()
	waiter, ok := h.pending[requestID]
	h.mu.Unlock()
	if !ok || waiter.conn != conn {
		return
	}
	select {
	case waiter.result <- response:
	default:
	}
}

func (h *runnerControlHub) register(runner domain.Runner, ws *websocket.Conn, supportsSSHHostKeyProbe, supportsDockerSandboxLimits, supportsPrivilegedSandbox bool) *runnerControlConn {
	c := &runnerControlConn{
		runnerID: runner.ID, sessionHash: runner.SessionTokenHash, ownerUserID: runner.OwnerUserID, ws: ws, supportsSSHHostKeyProbe: supportsSSHHostKeyProbe,
		supportsDockerSandboxLimits: supportsDockerSandboxLimits,
		supportsPrivilegedSandbox:   supportsPrivilegedSandbox,
		send:                        make(chan runnerControlMessage, 64), done: make(chan struct{}),
	}
	h.mu.Lock()
	old := h.conns[runner.ID]
	h.conns[runner.ID] = c
	close(h.registered)
	h.registered = make(chan struct{})
	h.mu.Unlock()
	if old != nil {
		old.close()
	}
	return c
}

func (h *runnerControlHub) unregister(c *runnerControlConn) {
	h.mu.Lock()
	if h.conns[c.runnerID] == c {
		delete(h.conns, c.runnerID)
		h.dropped[c.runnerID] = time.Now()
	}
	h.mu.Unlock()
	c.close()
}

// closeAll drops every runner socket so runners reconnect, e.g. to the
// process that took over the listener.
func (h *runnerControlHub) closeAll() {
	h.mu.Lock()
	conns := make([]*runnerControlConn, 0, len(h.conns))
	now := time.Now()
	for id, c := range h.conns {
		conns = append(conns, c)
		h.dropped[id] = now
	}
	h.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

// handOver relays later workspace requests through the successor process.
// Requests already on a runner socket may be mid-command or mid-write and
// cannot be replayed, so the sockets stay open until those finish (bounded by
// handoverDrain); then they close and runners reconnect to the successor.
func (h *runnerControlHub) handOver() {
	h.handedOver.Store(true)
	go h.closeWhenIdle(h.handoverDrain)
}

func (h *runnerControlHub) closeWhenIdle(limit time.Duration) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		busy := len(h.pending)
		h.mu.Unlock()
		if busy == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.closeAll()
}

const runnerWorkspaceRelayPath = "/internal/runner-workspace"
const runnerWorkspaceRelayStream = "application/x-ndjson"

// runnerWorkspaceRelayLimit bounds relayed bodies; the runner socket itself
// accepts 20 MiB messages, the envelope adds a little JSON around them.
const runnerWorkspaceRelayLimit = 24 << 20

type runnerWorkspaceRelayRequest struct {
	RunnerID string                        `json:"runnerId"`
	Request  domain.RunnerWorkspaceRequest `json:"request"`
	Peer     bool                          `json:"peer,omitempty"`
}

type runnerWorkspaceRelayUpdate struct {
	Progress *domain.WorkspaceImageBuildProgress `json:"progress,omitempty"`
	Response *domain.RunnerWorkspaceResponse     `json:"response,omitempty"`
	Error    string                              `json:"error,omitempty"`
}

// handleRunnerWorkspaceRelay serves workspace RPCs that a handed-over
// predecessor relays to the runner sockets this process now holds. The
// predecessor already authorized and bound the request; this endpoint only
// accepts the shared service token and never relays again.
func handleRunnerWorkspaceRelay(e *engine.Engine, hub *runnerControlHub) gin.HandlerFunc {
	return func(c *gin.Context) {
		if e == nil || !e.ServiceTokenOK(c.GetHeader(engine.ControlTokenHeader)) {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		var input runnerWorkspaceRelayRequest
		if err := json.NewDecoder(io.LimitReader(c.Request.Body, runnerWorkspaceRelayLimit)).Decode(&input); err != nil || strings.TrimSpace(input.RunnerID) == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
			return
		}
		request := func(ctx context.Context) (domain.RunnerWorkspaceResponse, error) {
			if !input.Peer {
				return hub.requestRelayed(ctx, input.RunnerID, input.Request)
			}
			return hub.request(ctx, input.RunnerID, input.Request, false, true,
				func(conn *runnerControlConn, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceRequest, error) {
					return e.AuthorizeRunnerWorkspacePeer(conn.runnerID, conn.sessionHash, request)
				})
		}
		if c.GetHeader("Accept") == runnerWorkspaceRelayStream {
			streamRunnerWorkspaceRelay(c, request)
			return
		}
		response, err := request(c.Request.Context())
		if err != nil {
			status := http.StatusServiceUnavailable
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				status = http.StatusGatewayTimeout
			}
			if errors.Is(err, errRunnerWorkspacePeerScope) {
				status = http.StatusConflict
			}
			c.JSON(status, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, response)
	}
}

func streamRunnerWorkspaceRelay(c *gin.Context, request func(context.Context) (domain.RunnerWorkspaceResponse, error)) {
	ctx := c.Request.Context()
	c.Header("Content-Type", runnerWorkspaceRelayStream)
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	encoder := json.NewEncoder(c.Writer)
	send := func(update runnerWorkspaceRelayUpdate) {
		if ctx.Err() == nil && encoder.Encode(update) == nil {
			c.Writer.Flush()
		}
	}
	var mu sync.Mutex
	finished := false
	progressCtx := runtime.WithDockerBuildProgress(ctx, func(progress domain.WorkspaceImageBuildProgress) {
		mu.Lock()
		defer mu.Unlock()
		if !finished {
			send(runnerWorkspaceRelayUpdate{Progress: &progress})
		}
	})
	response, err := request(progressCtx)
	mu.Lock()
	defer mu.Unlock()
	finished = true
	if err != nil {
		send(runnerWorkspaceRelayUpdate{Error: err.Error()})
		return
	}
	send(runnerWorkspaceRelayUpdate{Response: &response})
}

// relayRunnerWorkspaceToSuccessor reaches runners through the process that
// took over the listener, over the API address this process was configured
// with (never a user-supplied address).
func relayRunnerWorkspaceToSuccessor(e *engine.Engine) runnerWorkspaceForwarder {
	return func(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		base, token := e.InternalAPI()
		if base == "" || token == "" {
			return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: handed-over process needs AGENTFLOW_CONTROL_TOKEN and an internal API URL to reach runners", errRunnerWorkspaceUnavailable)
		}
		return forwardRunnerWorkspace(ctx, base, token, runnerWorkspaceRelayRequest{RunnerID: runnerID, Request: request})
	}
}

var runnerWorkspaceRelayClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// newRunnerWorkspacePeer targets an explicitly configured API replica. It
// cannot derive a destination from an incoming request or follow redirects.
func newRunnerWorkspacePeer(rawURL string, e *engine.Engine) (runnerWorkspaceForwarder, error) {
	base, err := runnerWorkspacePeerOrigin(rawURL)
	if err != nil || base == "" {
		return nil, err
	}
	if e == nil {
		return nil, errors.New("Runner workspace peer requires an execution engine")
	}
	if _, token := e.InternalAPI(); token == "" {
		return nil, errors.New("Runner workspace peer requires AGENTFLOW_CONTROL_TOKEN")
	}
	return func(ctx context.Context, runnerID string, request domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
		_, token := e.InternalAPI()
		if token == "" {
			return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: Runner workspace peer authentication is unavailable", errRunnerWorkspaceUnavailable)
		}
		return forwardRunnerWorkspace(ctx, base, token, runnerWorkspaceRelayRequest{RunnerID: runnerID, Request: request, Peer: true})
	}, nil
}

func runnerWorkspacePeerOrigin(rawURL string) (string, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || u == nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Opaque != "" || u.RawPath != "" || u.Path != "" && u.Path != "/" || u.ForceQuery || u.RawQuery != "" || strings.Contains(rawURL, "#") {
		return "", errors.New("Runner workspace peer must be an absolute HTTP(S) API origin")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func forwardRunnerWorkspace(ctx context.Context, base, token string, input runnerWorkspaceRelayRequest) (domain.RunnerWorkspaceResponse, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return domain.RunnerWorkspaceResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+runnerWorkspaceRelayPath, bytes.NewReader(body))
	if err != nil {
		return domain.RunnerWorkspaceResponse{}, err
	}
	req.Header.Set(engine.ControlTokenHeader, token)
	req.Header.Set("Content-Type", "application/json")
	observeImageBuild := runtime.DockerBuildProgressObserver(ctx)
	if observeImageBuild != nil {
		req.Header.Set("Accept", runnerWorkspaceRelayStream)
	}
	res, err := runnerWorkspaceRelayClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return domain.RunnerWorkspaceResponse{}, ctx.Err()
		}
		return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: relay to workspace API: %v", errRunnerWorkspaceUnavailable, err)
	}
	defer res.Body.Close()
	reader := io.LimitReader(res.Body, runnerWorkspaceRelayLimit)
	if res.StatusCode != http.StatusOK {
		var failure struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(reader).Decode(&failure)
		if res.StatusCode == http.StatusGatewayTimeout && ctx.Err() != nil {
			return domain.RunnerWorkspaceResponse{}, ctx.Err()
		}
		return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: workspace API returned HTTP %d %s", errRunnerWorkspaceUnavailable, res.StatusCode, strings.TrimSpace(failure.Error))
	}
	decoder := json.NewDecoder(reader)
	if observeImageBuild != nil && res.Header.Get("Content-Type") == runnerWorkspaceRelayStream {
		return readRunnerWorkspaceRelayStream(decoder, observeImageBuild)
	}
	var response domain.RunnerWorkspaceResponse
	if err := decoder.Decode(&response); err != nil {
		return domain.RunnerWorkspaceResponse{}, fmt.Errorf("relay to workspace API: %w", err)
	}
	return response, nil
}

func readRunnerWorkspaceRelayStream(decoder *json.Decoder, observe func(domain.WorkspaceImageBuildProgress)) (domain.RunnerWorkspaceResponse, error) {
	for {
		var update runnerWorkspaceRelayUpdate
		if err := decoder.Decode(&update); err != nil {
			return domain.RunnerWorkspaceResponse{}, fmt.Errorf("relay to successor: %w", err)
		}
		switch {
		case update.Progress != nil:
			observe(*update.Progress)
		case update.Response != nil:
			return *update.Response, nil
		default:
			return domain.RunnerWorkspaceResponse{}, fmt.Errorf("%w: successor: %s", errRunnerWorkspaceUnavailable, update.Error)
		}
	}
}

func (h *runnerControlHub) sendControl(runnerID, taskID, desiredState string) {
	if runnerID == "" || taskID == "" || desiredState == "" {
		return
	}
	h.mu.Lock()
	c := h.conns[runnerID]
	h.mu.Unlock()
	if c == nil {
		return
	}
	msg := runnerControlMessage{Type: "task.control", TaskID: taskID, DesiredState: desiredState}
	select {
	case c.send <- msg:
		return
	case <-c.done:
		return
	default:
	}
	// Buffer is full. Do not tear the socket down: that would force a
	// reconnect and push cancel onto the lease-renew path. Deliver in the
	// background so Pause/Cancel stay non-blocking.
	go func() {
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case c.send <- msg:
		case <-c.done:
		case <-timer.C:
		}
	}()
}

func (c *runnerControlConn) close() {
	c.once.Do(func() {
		close(c.done)
		if c.ws != nil {
			_ = c.ws.Close()
		}
	})
}

func (c *runnerControlConn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *runnerControlConn) writeLoop() {
	ticker := time.NewTicker(runnerWSPingInterval)
	defer ticker.Stop()
	for {
		select {
		case message := <-c.send:
			_ = c.ws.SetWriteDeadline(time.Now().Add(runnerWSWriteTimeout))
			if err := c.ws.WriteJSON(message); err != nil {
				c.close()
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(runnerWSWriteTimeout))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.close()
				return
			}
		case <-c.done:
			return
		}
	}
}

var runnerWSUpgrader = websocket.Upgrader{
	HandshakeTimeout: 10 * time.Second,
	ReadBufferSize:   1024,
	WriteBufferSize:  1024,
}

type legacyRunnerToolRequestKey struct{}

// runnerControlConnect 升级 /runners/ws 连接并进入控制消息循环。
// 路由: g.GET("/runners/ws", h.runnerControlConnect)
func (h *runnersHandlers) runnerControlConnect(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	ws, err := runnerWSUpgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	conn := h.runnerControls.register(runner, ws, c.GetHeader(domain.RunnerSSHHostKeyProbeHeader) == "1",
		c.GetHeader(domain.RunnerDockerSandboxLimitsHeader) == "1", c.GetHeader(domain.RunnerPrivilegedSandboxHeader) == "1")
	defer h.runnerControls.unregister(conn)
	connCtx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	var toolCancels sync.Map // request ID -> context.CancelFunc
	go conn.writeLoop()
	ws.SetReadLimit(20 << 20)
	_ = ws.SetReadDeadline(time.Now().Add(runnerWSReadTimeout))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(runnerWSReadTimeout))
	})
	for {
		var input runnerControlMessage
		if err := ws.ReadJSON(&input); err != nil {
			return
		}
		_ = ws.SetReadDeadline(time.Now().Add(runnerWSReadTimeout))
		if input.Type == "agent_tool.cancel" {
			if stop, ok := toolCancels.Load(input.RequestID); ok {
				stop.(context.CancelFunc)()
			}
			continue
		}
		if input.Type == "agent_tool.request" && input.ToolRequest != nil {
			toolCtx, stop := context.WithCancel(connCtx)
			if _, duplicate := toolCancels.LoadOrStore(input.RequestID, stop); duplicate {
				stop()
				continue
			}
			go func(input runnerControlMessage) {
				defer toolCancels.Delete(input.RequestID)
				defer stop()
				result := domain.RunnerToolResponse{}
				session, ok := agentToolSessions.get(input.ToolRequest.Token)
				if !ok || session.ExecutionRunnerID != runner.ID {
					result.Error = "invalid conversation gateway"
				} else {
					var request agentToolRPCRequest
					if err := json.Unmarshal(input.ToolRequest.Body, &request); err != nil {
						result.Error = "invalid tool request"
					} else {
						ctx := withAgentToolToken(toolCtx, input.ToolRequest.Token)
						if !input.ToolRequest.SupportsCancel {
							ctx = context.WithValue(ctx, legacyRunnerToolRequestKey{}, true)
						}
						response := (&agentToolGateway{deps: h.deps}).handleRPC(ctx, session, request)
						if response != nil {
							result.Body, _ = json.Marshal(response)
						}
					}
				}
				select {
				case conn.send <- runnerControlMessage{Type: "agent_tool.response", RequestID: input.RequestID, ToolResponse: &result}:
				case <-toolCtx.Done():
				case <-conn.done:
				}
			}(input)
			continue
		}
		if input.Type == "workspace.response" && input.WorkspaceResponse != nil {
			h.runnerControls.resolveWorkspace(conn, input.RequestID, *input.WorkspaceResponse)
			continue
		}
		if input.Type == "workspace.image_progress" && input.ImageBuildProgress != nil {
			h.runnerControls.reportImageBuild(conn, input.RequestID, *input.ImageBuildProgress)
			continue
		}
		if input.Type != "hello" {
			continue
		}
		// Reconcile tasks already running when this socket connected. This
		// closes the race between a durable cancellation and reconnect.
		for _, taskID := range input.ActiveTaskIDs {
			task, found := h.taskStore.RunnerTaskControl(taskID)
			if !found || task.LeaseOwner != runner.ID || task.DesiredState == "" {
				continue
			}
			if task.DesiredState == domain.RunnerTaskDesiredCancel {
				h.runnerControls.sendControl(runner.ID, task.ID, task.DesiredState)
			}
		}
	}
}
