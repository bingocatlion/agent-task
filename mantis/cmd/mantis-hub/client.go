package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

type apiClient struct{ base, token string }

var cliHTTP = &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func newClient(raw, token string) (apiClient, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return apiClient{}, errors.New("invalid Hub URL")
	}
	if u.Scheme != "https" {
		ip := net.ParseIP(u.Hostname())
		if u.Scheme != "http" || (u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback())) {
			return apiClient{}, errors.New("use HTTPS for remote Hub connections")
		}
	}
	return apiClient{strings.TrimRight(u.String(), "/"), token}, nil
}

func (c apiClient) call(ctx context.Context, method, path string, input, out any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+hub.APIPrefix+path, body)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cliHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(io.LimitReader(resp.Body, 16<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var fault hub.Fault
		if err := dec.Decode(&fault); err != nil || fault.Code == "" {
			return fmt.Errorf("Hub returned HTTP %d", resp.StatusCode)
		}
		return &fault
	}
	return dec.Decode(out)
}

func command(ctx context.Context, name string, args []string) error {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub URL")
	project := flags.String("project", "", "Project ID")
	change := flags.String("change", "", "OpenSpec change key")
	file := flags.String("file", "tasks.md", "Path to tasks.md")
	agentName := flags.String("name", "", "Agent name")
	id := flags.String("id", "", "Task or Agent ID")
	note := flags.String("note", "", "Review feedback")
	goal := flags.String("goal", "", "Plan objective")
	dir := flags.String("dir", "", "Local workspace or memory directory")
	machine := flags.String("machine", "", "Backup origin machine name")
	scope := flags.String("scope", "write", "Agent credential scope")
	code := flags.String("code", "", "Single-use enrollment code; prefer MANTIS_ENROLL_CODE")
	seq := flags.Bool("sequential", false, "Make each task depend on the preceding task in the same group")
	watch := flags.Duration("watch", 0, "Repeat synchronization at this interval")
	unblock := flags.String("unblock-on", "review", "Unblock dependent work on review or done")
	target := flags.String("target", "codex", "Rule renderer: codex, claude, or cursor")
	version := flags.Int("version", 0, "Pin a rule version; use 0 for latest")
	priority := flags.Int("priority", 0, "Rule priority; earlier rules have smaller values")
	verdict := flags.String("verdict", "approve", "Approve or reject")
	reviewRevision := flags.Int("expected-submission-revision", 0, "Review the inspected submission revision")
	reviewRequest := flags.String("review-request-id", "", "Stable request ID for retrying a review")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_TOKEN")
	if token == "" {
		token = os.Getenv("MANTIS_OWNER_TOKEN")
	}
	c, err := newClient(*base, token)
	if err != nil {
		return err
	}
	var result any
	p := url.PathEscape(*project)
	switch name {
	case "project":
		err = c.call(ctx, http.MethodPost, "/projects", hub.Project{ID: *project, UnblockOn: *unblock}, &result)
	case "agent":
		err = c.call(ctx, http.MethodPost, "/agents", hub.AgentInput{Project: *project, Name: *agentName, Scope: *scope}, &result)
	case "enrollment":
		err = c.call(ctx, http.MethodPost, "/agents/enrollment", hub.AgentInput{Project: *project, Scope: *scope}, &result)
	case "enroll":
		if *code == "" {
			*code = os.Getenv("MANTIS_ENROLL_CODE")
		}
		err = c.call(ctx, http.MethodPost, "/agents/enroll", hub.EnrollInput{Code: *code, Name: *agentName}, &result)
	case "rotate":
		err = c.call(ctx, http.MethodPost, "/agents/"+url.PathEscape(*id)+"/rotate", nil, &result)
	case "rules-publish":
		body, readErr := os.ReadFile(*file)
		if readErr != nil {
			return readErr
		}
		err = c.call(ctx, http.MethodPost, "/rules", hub.RuleInput{Slug: *id, Body: string(body)}, &result)
	case "rules-bind":
		input := hub.RuleBinding{Project: *project, Slug: *id, Priority: *priority}
		if *version != 0 {
			input.Version = version
		}
		err = c.call(ctx, http.MethodPost, "/rules/bind", input, &result)
	case "rules-get":
		err = c.call(ctx, http.MethodPost, "/rules/resolve", hub.RuleQuery{Project: *project, Target: *target}, &result)
	case "backup":
		return backup(ctx, c, *project, *machine, *dir, *watch)
	case "restore":
		return restore(ctx, c, *project, *machine, *dir, *file)
	case "revoke":
		err = c.call(ctx, http.MethodDelete, "/agents/"+url.PathEscape(*id), nil, &result)
	case "list":
		err = c.call(ctx, http.MethodGet, "/projects/"+p+"/tasks", nil, &result)
	case "review":
		input := hub.ReviewInput{Project: *project, TaskID: *id, Verdict: *verdict, Note: *note, RequestID: *reviewRequest}
		if *reviewRevision != 0 {
			input.ExpectedRevision = reviewRevision
		}
		result, err = reviewTask(ctx, c, input)
	case "import":
		buf, readErr := os.ReadFile(*file)
		if readErr != nil {
			return readErr
		}
		items, parseErr := openspecfile.Parse(buf, *seq)
		if parseErr != nil {
			return parseErr
		}
		input := hub.ImportInput{Project: *project, Change: *change, Goal: *goal}
		for _, i := range items {
			input.Entries = append(input.Entries, i.Entry)
		}
		err = c.call(ctx, http.MethodPost, "/openspec/import", input, &result)
	case "sync":
		return synchronize(ctx, c, *project, *change, *file, *watch)
	default:
		return fmt.Errorf("unknown Hub command %q", name)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// reviewTask binds a CLI decision to the inspected revision and a repeatable request ID.
func reviewTask(ctx context.Context, c apiClient, input hub.ReviewInput) (hub.TaskDetail, error) {
	if input.ExpectedRevision == nil {
		var task hub.TaskDetail
		path := "/projects/" + url.PathEscape(input.Project) + "/tasks/" + url.PathEscape(input.TaskID)
		if err := c.call(ctx, http.MethodGet, path, nil, &task); err != nil {
			return hub.TaskDetail{}, err
		}
		input.ExpectedRevision = &task.Attempt
	}
	if input.RequestID == "" {
		payload, err := json.Marshal(input)
		if err != nil {
			return hub.TaskDetail{}, err
		}
		input.RequestID = fmt.Sprintf("review-%x", sha256.Sum256(payload))
	}
	var result hub.TaskDetail
	err := c.call(ctx, http.MethodPost, "/tasks/review", input, &result)
	return result, err
}

func synchronize(ctx context.Context, c apiClient, project, change, file string, interval time.Duration) error {
	sync := func() error {
		var pending []hub.PendingTask
		path := "/projects/" + url.PathEscape(project) + "/changes/" + url.PathEscape(change) + "/pending"
		if err := c.call(ctx, http.MethodGet, path, nil, &pending); err != nil {
			return err
		}
		changed, err := openspecfile.Writeback(file, pending)
		if err != nil {
			var conflict *openspecfile.Conflict
			if errors.As(err, &conflict) {
				var result any
				report := hub.SyncInput{Project: project, Change: change, Tasks: conflict.Tasks}
				return errors.Join(err, c.call(ctx, http.MethodPost, "/openspec/conflict", report, &result))
			}
			return err
		}
		if len(pending) > 0 {
			var result any
			if err := c.call(ctx, http.MethodPost, "/openspec/ack", hub.SyncInput{Project: project, Change: change, Tasks: pending}, &result); err != nil {
				return err
			}
		}
		if changed > 0 || len(pending) > 0 || interval == 0 {
			return json.NewEncoder(os.Stdout).Encode(map[string]int{"written": changed, "acknowledged": len(pending)})
		}
		return nil
	}
	return repeat(ctx, interval, sync)
}

func repeat(ctx context.Context, interval time.Duration, operation func() error) error {
	if interval < 0 {
		return errors.New("watch interval cannot be negative")
	}
	if interval == 0 {
		return operation()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := operation(); err != nil && ctx.Err() == nil {
			slog.Warn("Hub synchronization will retry", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
