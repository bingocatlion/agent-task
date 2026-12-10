// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"mantis.local/mantis/hub"
)

func managedDispatchControl(store *hub.Store, platform apiClient) hub.DispatchControlStep {
	return func(ctx context.Context, actor hub.Actor, in hub.DispatchControlInput) (hub.Dispatch, error) {
		if prior, found, err := store.ReadRunnerControlReceipt(ctx, actor, in); err != nil || found {
			return prior, err
		}
		if in.Action == "cancel" && in.ControlRequestID != "" {
			return store.RequestRunnerCancellationWithReceipt(ctx, actor, platform.base, in)
		}
		current, err := store.BeginDispatchControl(ctx, actor, in)
		if err != nil {
			return current, err
		}
		if in.Action == "retry" {
			return retrySettledDispatch(ctx, store, platform, actor, in, current)
		}
		if current.Terminal() {
			if in.Action == "release" && (current.ReleasePending || in.ControlRequestID != "") {
				return store.ApplyDispatchObservation(ctx, actor, in, hub.DispatchUpdate{})
			}
			return current, nil
		}

		if in.ControlRequestID != "" {
			return current, &hub.Fault{Code: "CONFLICT", Message: "Release requires a settled dispatch."}
		}
		return reconcileRunnerDispatch(ctx, platform, current, func(observed hub.DispatchUpdate) (hub.Dispatch, error) {
			return store.ApplyDispatchObservation(ctx, actor, in, observed)
		})
	}
}

func reconcileRunnerDispatch(ctx context.Context, platform apiClient, current hub.Dispatch, apply func(hub.DispatchUpdate) (hub.Dispatch, error)) (hub.Dispatch, error) {
	run, err := loopForgeKeyOperation(ctx, platform, current, current.CancelRequested)
	if errors.Is(err, errLoopForgeDispatchSealed) && current.CancelRequested && current.RunID == "" {
		return apply(hub.DispatchUpdate{Status: "cancelled"})
	}
	if errors.Is(err, errLoopForgeDispatchMissing) && current.RunID == "" && !current.CancelRequested {
		return current, nil
	}
	if err != nil || (current.RunID != "" && current.RunID != run.ID) {
		slog.Warn("Hub could not verify dispatch control target", "dispatch_key", current.Key, "error", err)
		return current, &hub.Fault{Code: "CONFLICT", Message: "The platform could not verify the dispatch. Occupancy is retained."}
	}
	if run.Settled && run.terminal() {
		status, result := run.outcome()
		return apply(hub.DispatchUpdate{RunID: run.ID, Status: status, Result: result})
	}
	linked, err := apply(hub.DispatchUpdate{RunID: run.ID, Status: "running"})
	if err != nil || linked.Terminal() || !linked.CancelRequested || run.terminal() {
		return linked, err
	}
	if err := cancelLoopForgeRun(ctx, platform, run.ID); err != nil {
		slog.Warn("Hub has not confirmed the platform cancellation request", "dispatch_key", current.Key, "error", err)
	}
	return linked, nil
}

func retrySettledDispatch(ctx context.Context, store *hub.Store, platform apiClient, owner hub.Actor, in hub.DispatchControlInput, current hub.Dispatch) (hub.Dispatch, error) {
	if current.ReleasePending || (current.Status != "failed" && current.Status != "cancelled") {
		return current, &hub.Fault{Code: "CONFLICT", Message: "Only a settled failed or cancelled attempt can be retried after releasing occupancy."}
	}
	if err := verifySettledDispatch(ctx, platform, current); err != nil {
		return current, err
	}
	return store.RequeueSettledDispatch(ctx, owner, in, current)
}

func verifySettledDispatch(ctx context.Context, platform apiClient, current hub.Dispatch) error {
	run, err := getLoopForgeRunByDispatch(ctx, platform, current)
	sealed := current.RunID == "" && current.Status == "cancelled" && errors.Is(err, errLoopForgeDispatchSealed)
	confirmed := err == nil && current.RunID != "" && run.ID == current.RunID && run.Settled && run.terminal() && run.Status == current.Status
	if !sealed && !confirmed {
		return &hub.Fault{Code: "CONFLICT", Message: "The platform did not confirm that the old execution has stopped."}
	}
	return nil
}

func dispatchControlCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("dispatch-reconcile", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub base URL")
	project := flags.String("project", "", "Hub project ID")
	request := flags.String("request-id", "", "Existing dispatch request ID")
	controlID := flags.String("control-request-id", "", "Stable request ID for cancellation, settled release or retry")
	action := flags.String("action", "inspect", "Inspect, cancel, release, or retry an existing dispatch")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_OWNER_TOKEN")
	if token == "" {
		return errors.New("set MANTIS_OWNER_TOKEN to reconcile an execution")
	}
	client, err := newClient(*base, token)
	if err != nil {
		return err
	}
	const path = "/dispatches/reconcile"
	input := hub.DispatchControlInput{Project: *project, RequestID: *request, Action: *action, ControlRequestID: *controlID}
	if input.ControlRequestID != "" {
		receipt := checkedReceipt[hub.Dispatch]{matches: input.MatchesReply}
		if err := client.postWithReceipt(ctx, path, input, &receipt); err != nil {
			return fmt.Errorf("dispatch-reconcile (-control-request-id %q): %w", input.ControlRequestID, err)
		}
		return json.NewEncoder(os.Stdout).Encode(receipt.value)
	}
	var result hub.Dispatch
	if err := client.call(ctx, http.MethodPost, path, input, &result); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
