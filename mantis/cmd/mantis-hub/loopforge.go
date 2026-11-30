package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"mantis.local/mantis/hub"
)

const loopForgeRuns = "/api/runs"

type loopForgeRun struct {
	ID               string                    `json:"id"`
	Status           string                    `json:"status"`
	Nodes            map[string]*loopForgeNode `json:"nodes"`
	ExecutionContext struct {
		RunnerID string `json:"executionRunnerId"`
	} `json:"executionContext"`
}

type loopForgeNode struct {
	Status string `json:"status"`
	Output string `json:"output"`
	Error  string `json:"error"`
}

// startLoopForgeRun uses the public run API. This endpoint must never be retried automatically.
func startLoopForgeRun(ctx context.Context, c apiClient, in hub.DispatchInput, task hub.Dispatch) (loopForgeRun, error) {
	payload := struct {
		WorkflowID string `json:"workflowId"`
		ProjectID  string `json:"projectId"`
		Input      string `json:"input"`
	}{
		WorkflowID: in.WorkflowID, ProjectID: in.PlatformProject,
		Input: fmt.Sprintf("Mantis Hub task %s (project %s, attempt %d, dispatch %s)\n\n%s",
			task.TaskID, in.Project, task.Attempt, in.RequestID, task.Title),
	}
	var run loopForgeRun
	if err := callLoopForge(ctx, c, http.MethodPost, loopForgeRuns, payload, http.StatusCreated, &run); err != nil {
		return run, err
	}
	if run.ID == "" {
		return run, errors.New("LoopForge returned no run ID")
	}
	return run, nil
}

// getLoopForgeRun reads the exact run previously returned by LoopForge.
func getLoopForgeRun(ctx context.Context, c apiClient, id string) (loopForgeRun, error) {
	var run loopForgeRun
	err := callLoopForge(ctx, c, http.MethodGet, loopForgeRuns+"/"+url.PathEscape(id), nil, http.StatusOK, &run)
	if err == nil && run.ID != id {
		err = errors.New("LoopForge returned a different run ID")
	}
	return run, err
}

// callLoopForge sends the platform credential only to the configured base URL.
func callLoopForge(ctx context.Context, c apiClient, method, path string, input any, status int, result any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cliHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		return fmt.Errorf("LoopForge returned HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(result)
}

// terminal applies the platform run vocabulary and waits for active nodes to settle.
func (r loopForgeRun) terminal() bool {
	if r.Status != "succeeded" && r.Status != "failed" && r.Status != "cancelled" {
		return false
	}
	for _, node := range r.Nodes {
		if node != nil && (node.Status == "running" || node.Status == "pending_input") {
			return false
		}
	}
	return true
}

// summary collects node outputs in a stable order within the Hub note budget.
func (r loopForgeRun) summary() string {
	ids := make([]string, 0, len(r.Nodes))
	for id := range r.Nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var result strings.Builder
	for _, id := range ids {
		if node := r.Nodes[id]; node != nil {
			fmt.Fprintf(&result, "%s (%s)\n%s\n%s\n", id, node.Status, node.Output, node.Error)
		}
		if result.Len() >= hub.MaxDispatchResult {
			break
		}
	}
	out := strings.TrimSpace(result.String())
	if len(out) > hub.MaxDispatchResult {
		out = strings.ToValidUTF8(out[:hub.MaxDispatchResult], "")
	}
	return out
}

// outcome supplies the terminal verdict and result summary for the Hub.
func (r loopForgeRun) outcome() (string, string) {
	summary := r.summary()
	runnerID := strings.TrimSpace(r.ExecutionContext.RunnerID)
	if runnerID == "" && r.Status == "succeeded" {
		return "failed", "LoopForge reported success without a Runner assignment."
	}
	if runnerID == "" {
		return r.Status, summary
	}
	result := "Runner " + runnerID + "\n\n" + summary
	if len(result) > hub.MaxDispatchResult {
		result = strings.ToValidUTF8(result[:hub.MaxDispatchResult], "")
	}
	return r.Status, result
}
