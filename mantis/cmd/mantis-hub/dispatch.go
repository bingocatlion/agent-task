package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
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
	if hubToken == "" {
		return errors.New("set MANTIS_TOKEN to the Hub Agent credential")
	}
	client, err := newClient(*base, hubToken)
	if err != nil {
		return err
	}
	input := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: *project, Change: *change}, RequestID: *request,
		BaseURL: strings.TrimRight(*platform, "/"), WorkflowID: *workflow, PlatformProject: *platformProject}
	ctx, cancel := context.WithTimeout(ctx, *wait)
	defer cancel()
	result, err := executeDispatch(ctx, client, input, *poll)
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

// executeDispatch asks the Hub to advance one authenticated server-side dispatch at a time.
func executeDispatch(ctx context.Context, client apiClient, in hub.DispatchInput, poll time.Duration) (hub.Dispatch, error) {
	for {
		var current hub.Dispatch
		if err := client.call(ctx, "POST", "/dispatches/submit", in, &current); err != nil {
			return current, err
		}
		pending := current.Status == "running" || current.Status == "submitting" || current.Reconciling
		if !pending || current.CancelRequested {
			return current, nil
		}
		select {
		case <-ctx.Done():
			return current, fmt.Errorf("LoopForge run %s is pending; resume with the same request ID: %w", current.RunID, ctx.Err())
		case <-time.After(poll):
		}
	}
}

// managedDispatchStep never accepts a platform credential or a reconciliation verdict from a caller.
func managedDispatchStep(store *hub.Store, platform apiClient) hub.DispatchStep {
	return func(ctx context.Context, actor hub.Actor, in hub.DispatchInput) (hub.Dispatch, error) {
		if in.Resume {
			current, err := store.ResumeManualDispatch(ctx, actor, in.Project, in.RequestID)
			if err != nil || current.Terminal() || current.CancelRequested {
				return current, err
			}
			if current.Target == nil || current.Target.BaseURL != platform.base {
				return current, &hub.Fault{Code: "CONFLICT", Message: "The saved dispatch binding does not match the configured platform."}
			}
			return processRunnerDispatch(ctx, store, platform, hub.RunnerDispatchRef{Project: in.Project, RequestID: in.RequestID})
		}
		if strings.TrimRight(in.BaseURL, "/") != platform.base {
			slog.Warn("Hub dispatch denied for an unconfigured execution instance", "project", in.Project, "agent", actor.ID)
			return hub.Dispatch{}, &hub.Fault{Code: "FORBIDDEN", Message: "The Hub has no server credential for that LoopForge instance."}
		}
		current, err := store.ReserveKeyedDispatch(ctx, actor, in)
		if err != nil {
			return hub.Dispatch{}, err
		}
		if current == nil {
			return hub.Dispatch{}, &hub.Fault{Code: "CONFLICT", Message: "No eligible Hub task in the selected project or change."}
		}
		return processRunnerDispatch(ctx, store, platform, hub.RunnerDispatchRef{Project: in.Project, RequestID: in.RequestID})
	}
}

func processRunnerDispatch(ctx context.Context, store *hub.Store, platform apiClient, ref hub.RunnerDispatchRef) (hub.Dispatch, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	work, err := store.ClaimRunnerDispatch(ctx, platform.base, ref)
	if err != nil || work.ClaimID == "" {
		return work.Dispatch, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := store.ReleaseRunnerDispatch(cleanup, ref, work.ClaimID); err != nil {
			slog.Warn("Hub could not release Runner outbox claim", "project", ref.Project, "request", ref.RequestID, "error", err)
		}
	}()
	if !work.CanAdvance {
		return reconcileRunnerDispatch(ctx, platform, work.Dispatch, func(observed hub.DispatchUpdate) (hub.Dispatch, error) {
			return store.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observed)
		})
	}
	in := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: ref.Project}, RequestID: ref.RequestID,
		BaseURL: work.Dispatch.Target.BaseURL, PlatformProject: work.Dispatch.Target.PlatformProject, WorkflowID: work.Dispatch.Target.WorkflowID}
	return advanceManagedDispatch(ctx, store, platform, work.Actor, in, work.Dispatch)
}

func advanceManagedDispatch(ctx context.Context, store *hub.Store, platform apiClient, actor hub.Actor, in hub.DispatchInput, current hub.Dispatch) (hub.Dispatch, error) {
	if current.CancelRequested {
		return current, nil
	}
	update := hub.DispatchUpdate{Project: in.Project, RequestID: in.RequestID, RunID: current.RunID, Status: "running"}
	switch current.Status {
	case "submitting", "unresolved":
		if !current.KeyedCreation() {
			return current, &hub.Fault{Code: "CONFLICT", Message: "A legacy submission has no safe replay path. Verify it on the execution platform."}
		}
		run, err := getLoopForgeRunByDispatch(ctx, platform, current)
		if errors.Is(err, errLoopForgeDispatchMissing) {
			if current.Automatic {
				ready, err := loopForgeRunnerReady(ctx, platform, *current.Target)
				if err != nil || !ready {
					return current, err
				}
				allowed, err := store.AutomaticDispatchPermitted(ctx, actor, *current.Target)
				if err != nil || !allowed {
					return current, err
				}
			}
			run, err = startLoopForgeRun(ctx, platform, in, current)
		}
		if err != nil {
			slog.Warn("Hub could not confirm platform dispatch", "project", in.Project, "request", in.RequestID, "error", err)
			update.Status = "unresolved"
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			recorded, recordErr := store.UpdateDispatch(cleanup, actor, update)
			if recordErr != nil {
				return recorded, errors.Join(err, recordErr)
			}
			return recorded, nil
		}
		update.RunID = run.ID
	case "running":
		// Continue from the durable upstream run ID.
	default:
		return current, nil
	}
	linked, err := store.UpdateDispatch(ctx, actor, update)
	if err != nil || linked.Status != "running" || linked.CancelRequested {
		return linked, err
	}
	run, err := getLoopForgeRun(ctx, platform, linked.RunID)
	if err != nil {
		return linked, err
	}
	if (linked.KeyedCreation() && !run.matchesDispatch(linked)) ||
		(!linked.KeyedCreation() && linked.Target != nil && run.ExecutionContext.RunnerID != linked.Target.RunnerID) {
		return linked, &hub.Fault{Code: "CONFLICT", Message: "The platform run does not match the Hub's authorized Runner."}
	}
	if run.terminal() {
		if linked.KeyedCreation() {
			confirmed, err := getLoopForgeRunByDispatch(ctx, platform, linked)
			if err != nil {
				return linked, err
			}
			if confirmed.ID != linked.RunID {
				return linked, &hub.Fault{Code: "CONFLICT", Message: "The platform run does not match the Hub's dispatch key."}
			}
			if !confirmed.Settled || !confirmed.terminal() {
				return linked, nil
			}
			update.Status, update.Result = confirmed.outcome()
			return store.ApplyVerifiedDispatchResult(ctx, actor, update)
		}
		update.Status, update.Result = run.outcome()
		return store.UpdateDispatch(ctx, actor, update)
	}
	return linked, nil
}

// dispatchBindingCommand configures the execution placement using an Owner credential.
func dispatchBindingCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("dispatch-bind", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub base URL")
	project := flags.String("project", "", "Hub project ID")
	platform := flags.String("loopforge-url", os.Getenv("MANTIS_LOOPFORGE_URL"), "LoopForge base URL")
	platformProject := flags.String("loopforge-project", "", "LoopForge project ID")
	workflow := flags.String("workflow", "", "LoopForge workflow ID")
	runner := flags.String("runner", "", "Exact LoopForge Runner ID")
	disable := flags.Bool("disable", false, "Disable this target binding")
	request := flags.String("request-id", "", "Stable request ID for this configuration change")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_OWNER_TOKEN")
	if token == "" {
		return errors.New("set MANTIS_OWNER_TOKEN to configure dispatch bindings")
	}
	client, err := newClient(*base, token)
	if err != nil {
		return err
	}
	input := hub.DispatchBinding{Project: *project, BaseURL: *platform, PlatformProject: *platformProject,
		WorkflowID: *workflow, RunnerID: *runner, Enabled: !*disable, RequestID: *request}
	var result hub.DispatchBinding
	if err := client.call(ctx, "POST", "/dispatches/bindings", input, &result); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
