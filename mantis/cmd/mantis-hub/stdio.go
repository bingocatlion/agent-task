package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

const (
	stdioIdleLimit         = 60 * time.Minute
	stdioHeartbeatInterval = 10 * time.Minute
)

type bearerTransport struct{ token string }

func (t bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(req)
}

type proxyLeases struct {
	mu     sync.Mutex
	active time.Time
	leases map[string]proxyLease
}

type proxyLease struct {
	hub.LeaseInput
	attempt int
}

func (p *proxyLeases) record(name string, arguments []byte, result *mcp.CallToolResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active = time.Now()
	if result.IsError {
		return
	}
	data, err := json.Marshal(result.StructuredContent)
	if err != nil {
		return
	}
	switch name {
	case "next_task":
		var value struct {
			Data *hub.Claim `json:"data"`
		}
		if json.Unmarshal(data, &value) == nil && value.Data != nil {
			p.remember(value.Data)
		}
	case "handoff":
		var input hub.LeaseInput
		if json.Unmarshal(arguments, &input) == nil && p.leases[input.TaskID].ClaimToken == input.ClaimToken {
			delete(p.leases, input.TaskID)
		}
		var value struct {
			Data hub.HandoffResult `json:"data"`
		}
		if json.Unmarshal(data, &value) == nil && value.Data.Next != nil {
			p.remember(value.Data.Next)
		}
	}
}
func (p *proxyLeases) remember(claim *hub.Claim) {
	if current, ok := p.leases[claim.ID]; ok && claim.Attempt <= current.attempt {
		return
	}
	p.leases[claim.ID] = proxyLease{
		LeaseInput: hub.LeaseInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token},
		attempt:    claim.Attempt,
	}
}
func (p *proxyLeases) renew(ctx context.Context, heartbeat func(context.Context, hub.LeaseInput) error) {
	p.mu.Lock()
	if time.Since(p.active) >= stdioIdleLimit {
		p.mu.Unlock()
		return
	}
	leases := make([]hub.LeaseInput, 0, len(p.leases))
	for _, lease := range p.leases {
		leases = append(leases, lease.LeaseInput)
	}
	p.mu.Unlock()
	for _, lease := range leases {
		if err := heartbeat(ctx, lease); err != nil {
			var f *hub.Fault
			if errors.As(err, &f) && (f.Code == "LEASE_LOST" || f.Code == "UNAUTHORIZED") {
				p.mu.Lock()
				if p.leases[lease.TaskID].ClaimToken == lease.ClaimToken {
					delete(p.leases, lease.TaskID)
				}
				p.mu.Unlock()
			}
			slog.Debug("stdio task renewal failed", "task", lease.TaskID)
		}
	}
}

// renewPeriodically stops when the proxy session closes. Tool activity controls
// whether each scheduled tick actually sends a heartbeat.
func (p *proxyLeases) renewPeriodically(ctx context.Context, interval time.Duration, heartbeat func(context.Context, hub.LeaseInput) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.renew(ctx, heartbeat)
		}
	}
}

func stdioProxy(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("stdio", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub URL")
	heartbeat := flags.Duration("heartbeat", stdioHeartbeatInterval, "Automatic heartbeat interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_TOKEN")
	if token == "" || *heartbeat <= 0 {
		return errors.New("set MANTIS_TOKEN and a positive -heartbeat interval")
	}
	c, err := newClient(*base, token)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	httpClient := &http.Client{Transport: bearerTransport{token}, CheckRedirect: cliHTTP.CheckRedirect, Timeout: 20 * time.Second}
	remote, err := mcp.NewClient(&mcp.Implementation{Name: "mantis-stdio", Version: "0.1.0"}, nil).Connect(ctx,
		&mcp.StreamableClientTransport{Endpoint: c.base + "/mcp", HTTPClient: httpClient, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
	if err != nil {
		return err
	}
	defer remote.Close()
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	server := mcp.NewServer(&mcp.Implementation{Name: "mantis-hub-stdio", Version: "0.1.0"}, nil)
	cursor := ""
	for {
		list, err := remote.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return err
		}
		for _, tool := range list.Tools {
			name := tool.Name
			server.AddTool(tool, func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				result, err := remote.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: r.Params.Arguments})
				if err == nil {
					state.record(name, r.Params.Arguments, result)
				}
				return result, err
			})
		}
		if list.NextCursor == "" {
			break
		}
		cursor = list.NextCursor
	}
	go state.renewPeriodically(ctx, *heartbeat, func(ctx context.Context, lease hub.LeaseInput) error {
		var out hub.TaskDetail
		return c.call(ctx, http.MethodPost, "/tasks/heartbeat", lease, &out)
	})
	err = server.Run(ctx, &mcp.StdioTransport{})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
