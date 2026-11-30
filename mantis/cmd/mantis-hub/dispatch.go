package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"mantis.local/mantis/hub"
)

// dispatchCommand invokes one workflow or resumes reconciliation of the same request.
func dispatchCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("dispatch", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub base URL")
	project := flags.String("project", "", "Hub project ID")
	change := flags.String("change", "", "Optional Hub change filter")
	request := flags.String("request-id", "", "Stable request ID for this task dispatch")
	platform := flags.String("loopforge-url", os.Getenv("MANTIS_LOOPFORGE_URL"), "LoopForge base URL")
	platformProject := flags.String("loopforge-project", "", "LoopForge project ID")
	workflow := flags.String("workflow", "", "LoopForge workflow ID")
	wait := flags.Duration("timeout", 15*time.Minute, "How long to wait before reporting a resumable dispatch")
	poll := flags.Duration("poll-interval", 2*time.Second, "Run polling and Hub lease renewal interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*request) == "" || *wait <= 0 || *poll <= 0 {
		return errors.New("provide a request ID and positive timeout and polling interval")
	}
	hubToken := os.Getenv("MANTIS_TOKEN")
	platformToken := os.Getenv("MANTIS_LOOPFORGE_TOKEN")
	if hubToken == "" || platformToken == "" {
		return errors.New("set MANTIS_TOKEN and MANTIS_LOOPFORGE_TOKEN")
	}
	client, err := newClient(*base, hubToken)
	if err != nil {
		return err
	}
	loop, err := newClient(*platform, platformToken)
	if err != nil {
		return fmt.Errorf("invalid LoopForge base URL: %w", err)
	}
	input := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: *project, Change: *change}, RequestID: *request,
		BaseURL: loop.base, WorkflowID: *workflow, PlatformProject: *platformProject}
	ctx, cancel := context.WithTimeout(ctx, *wait)
	defer cancel()
	result, err := executeDispatch(ctx, client, loop, input, *poll)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	if result.Status != "succeeded" {
		return fmt.Errorf("LoopForge dispatch ended with status %s", result.Status)
	}
	return nil
}

// executeDispatch reserves a lease, starts one run, and polls that run until it can be reconciled.
func executeDispatch(ctx context.Context, client, loop apiClient, in hub.DispatchInput, poll time.Duration) (hub.Dispatch, error) {
	var current *hub.Dispatch
	if err := client.call(ctx, "POST", "/dispatches/reserve", in, &current); err != nil {
		return hub.Dispatch{}, err
	}
	if current == nil {
		return hub.Dispatch{}, errors.New("no eligible Hub task in the selected project or change")
	}
	update := hub.DispatchUpdate{Project: in.Project, RequestID: in.RequestID, RunID: current.RunID, Status: "running"}
	switch current.Status {
	case "submitting":
		if !current.Start {
			return *current, errors.New("previous submission has no recorded run ID; inspect LoopForge before retrying work")
		}
		run, err := startLoopForgeRun(ctx, loop, in, *current)
		if err != nil {
			update.Status = "unresolved"
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			var blocked hub.Dispatch
			recordErr := client.call(cleanup, "POST", "/dispatches/update", update, &blocked)
			return blocked, errors.Join(fmt.Errorf("LoopForge submission could not be confirmed for request %q: %w", in.RequestID, err), recordErr)
		}
		update.RunID = run.ID
	case "running":
		// The request ID resolves to a durable run ID. Only polling is allowed.
	default:
		return *current, nil
	}
	for {
		var linked hub.Dispatch
		if err := client.call(ctx, "POST", "/dispatches/update", update, &linked); err != nil {
			return linked, fmt.Errorf("could not link or renew LoopForge run %s: %w", update.RunID, err)
		}
		run, err := getLoopForgeRun(ctx, loop, update.RunID)
		if err != nil {
			return linked, fmt.Errorf("could not poll LoopForge run %s; resume with the same request ID: %w", update.RunID, err)
		}
		if run.terminal() {
			update.Status, update.Result = run.outcome()
			err = client.call(ctx, "POST", "/dispatches/update", update, &linked)
			return linked, err
		}
		select {
		case <-ctx.Done():
			return linked, fmt.Errorf("LoopForge run %s is pending; resume with the same request ID: %w", update.RunID, ctx.Err())
		case <-time.After(poll):
		}
	}
}
