package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"mantis.local/mantis/hub"
)

const loopForgeRuns = "/api/runs"

type loopForgeRun struct {
	ID               string                    `json:"id"`
	WorkflowID       string                    `json:"workflowId"`
	Status           string                    `json:"status"`
	Settled          bool                      `json:"dispatchSettled"`
	Nodes            map[string]*loopForgeNode `json:"nodes"`
	ExecutionContext struct {
		RunnerID  string `json:"executionRunnerId"`
		ProjectID string `json:"projectId"`
		Pool      string `json:"executionPool"`
		Mode      string `json:"executionMode"`
	} `json:"executionContext"`
}

type loopForgeNode struct {
	Status string `json:"status"`
	Output string `json:"output"`
	Error  string `json:"error"`
}

// startLoopForgeRun creates the exact keyed run and confirms an ambiguous response by lookup.
func startLoopForgeRun(ctx context.Context, c apiClient, in hub.DispatchInput, task hub.Dispatch) (run loopForgeRun, fromLookup bool, err error) {
	target := task.Target
	if !task.KeyedCreation() || target == nil || target.RunnerID == "" ||
		target.BaseURL != c.base || target.PlatformProject != in.PlatformProject || target.WorkflowID != in.WorkflowID {
		return loopForgeRun{}, false, errors.New("Hub returned no matching Runner binding for this dispatch")
	}
	payload := struct {
		WorkflowID  string `json:"workflowId"`
		ProjectID   string `json:"projectId"`
		Input       string `json:"input"`
		RunnerID    string `json:"runnerId,omitempty"`
		Assignment  string `json:"assignment,omitempty"`
		DispatchKey string `json:"dispatchKey"`
	}{
		WorkflowID: target.WorkflowID, ProjectID: target.PlatformProject,
		Input: task.Input, RunnerID: target.RunnerID, DispatchKey: task.Key,
	}
	if target.RunnerID == hub.ProjectAutoRunnerTarget {
		payload.RunnerID, payload.Assignment = "", "auto"
	}
	err = callLoopForge(ctx, c, http.MethodPost, loopForgeRuns+"/dispatch", payload, http.StatusCreated, &run)
	var receiptID string
	if err == nil {
		if run.matchesDispatch(task) {
			return run, false, nil
		}
		if (run.WorkflowID != "" && run.WorkflowID != target.WorkflowID) ||
			(run.ExecutionContext.ProjectID != "" && run.ExecutionContext.ProjectID != target.PlatformProject) ||
			(run.ExecutionContext.RunnerID != "" && target.RunnerID != hub.ProjectAutoRunnerTarget && run.ExecutionContext.RunnerID != target.RunnerID) ||
			(run.ExecutionContext.Pool != "" && target.RunnerID == hub.ProjectAutoRunnerTarget && run.ExecutionContext.Pool != hub.ProjectAutoRunnerTarget) {
			return loopForgeRun{}, false, errors.New("LoopForge returned a run outside the dispatch binding")
		}
		receiptID = run.ID
		err = errors.New("LoopForge returned an incomplete dispatch receipt")
	}
	var response *loopForgeHTTPError
	if ctx.Err() != nil || (errors.As(err, &response) && response.status/100 != 5 && response.status != http.StatusRequestTimeout) {
		return loopForgeRun{}, false, err
	}
	// The platform may have committed before the response was lost or replaced.
	confirmed, lookupErr := getLoopForgeRunByDispatch(ctx, c, task)
	if lookupErr != nil {
		return loopForgeRun{}, false, errors.Join(err, lookupErr)
	}
	if receiptID != "" && confirmed.ID != receiptID {
		return loopForgeRun{}, false, errors.New("LoopForge dispatch lookup returned a different run ID than the receipt")
	}
	return confirmed, true, nil
}

var (
	errLoopForgeDispatchMissing = errors.New("LoopForge has no run for this dispatch key")
	errLoopForgeDispatchSealed  = errors.New("LoopForge sealed this key before run creation")
)

func getLoopForgeRunByDispatch(ctx context.Context, c apiClient, d hub.Dispatch) (loopForgeRun, error) {
	return loopForgeKeyOperation(ctx, c, d, false)
}

func loopForgeKeyOperation(ctx context.Context, c apiClient, d hub.Dispatch, seal bool) (loopForgeRun, error) {
	var run loopForgeRun
	if d.Target == nil || d.Target.BaseURL != c.base {
		return run, errors.New("dispatch is missing its authorized execution target")
	}
	key, project := url.PathEscape(d.Key), url.QueryEscape(d.Target.PlatformProject)
	method, path := http.MethodGet, loopForgeRuns+"/by-dispatch-key/"+key
	if seal {
		method, path = http.MethodPost, loopForgeRuns+"/dispatch/"+key+"/seal"
	}
	err := callLoopForge(ctx, c, method, path+"?projectId="+project, nil, http.StatusOK, &run)
	if err != nil {
		var status *loopForgeHTTPError
		if errors.As(err, &status) {
			if status.status == http.StatusNotFound && status.code == "dispatch_not_found" {
				return run, errLoopForgeDispatchMissing
			}
			if status.status == http.StatusGone && status.code == "dispatch_key_sealed" {
				return run, errLoopForgeDispatchSealed
			}
		}
		return run, err
	}
	if !run.matchesDispatch(d) {
		return loopForgeRun{}, errors.New("LoopForge returned a run outside the dispatch binding")
	}
	return run, nil
}

func cancelLoopForgeRun(ctx context.Context, c apiClient, runID string) error {
	var result struct {
		OK bool `json:"ok"`
	}
	if err := callLoopForge(ctx, c, http.MethodPost, loopForgeRuns+"/"+url.PathEscape(runID)+"/cancel", nil, http.StatusOK, &result); err != nil {
		return err
	}
	if !result.OK {
		return errors.New("LoopForge did not acknowledge the cancellation request")
	}
	return nil
}

func loopForgeRunnerReady(ctx context.Context, c apiClient, target hub.DispatchBinding) (bool, error) {
	if target.BaseURL != c.base {
		return false, errors.New("dispatch binding does not match the configured platform")
	}
	if target.RunnerID == hub.ProjectAutoRunnerTarget {
		var caps struct{ RunnerAutoAssignmentEnabled bool }
		if err := callLoopForge(ctx, c, http.MethodGet, "/api/capabilities", nil, http.StatusOK, &caps); err != nil {
			return false, err
		}
		return caps.RunnerAutoAssignmentEnabled, nil
	}
	var runners []struct {
		ID              string `json:"id"`
		Status          string `json:"status"`
		CanUseInProject bool   `json:"canUseInProject"`
	}
	if err := callLoopForge(ctx, c, http.MethodGet, "/api/runners?projectId="+url.QueryEscape(target.PlatformProject), nil, http.StatusOK, &runners); err != nil {
		return false, err
	}
	for _, runner := range runners {
		if runner.ID == target.RunnerID && runner.Status == "online" && runner.CanUseInProject {
			return true, nil
		}
	}
	return false, nil
}

func (r loopForgeRun) matchesDispatch(d hub.Dispatch) bool {
	if d.Target == nil || r.ID == "" || r.WorkflowID != d.Target.WorkflowID || r.ExecutionContext.ProjectID != d.Target.PlatformProject {
		return false
	}
	if d.Target.RunnerID != hub.ProjectAutoRunnerTarget {
		return r.ExecutionContext.RunnerID == d.Target.RunnerID
	}
	if r.ExecutionContext.Pool != hub.ProjectAutoRunnerTarget {
		return false
	}
	if r.ExecutionContext.RunnerID != "" {
		return r.ExecutionContext.Mode == "runner"
	}
	return r.ExecutionContext.Mode == "" && (r.Status == "queued" || r.Status == "failed" || r.Status == "cancelled")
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

type loopForgeHTTPError struct {
	status int
	code   string
}

func (e *loopForgeHTTPError) Error() string {
	return fmt.Sprintf("LoopForge returned HTTP %d", e.status)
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
	defer func() {
		if err := resp.Body.Close(); err != nil {
			slog.Debug("LoopForge response body close failed", "error", err)
		}
	}()
	if resp.StatusCode != status {
		var payload struct {
			Code string `json:"code"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&payload); err != nil {
			return &loopForgeHTTPError{status: resp.StatusCode}
		}
		return &loopForgeHTTPError{status: resp.StatusCode, code: payload.Code}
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
