// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/url"
	"os"
	"time"

	"mantis.local/mantis/hub"
)

func runAutomaticDispatch(ctx context.Context, store *hub.Store, platform apiClient, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		automaticDispatchCycle(ctx, store, platform)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func automaticDispatchCycle(ctx context.Context, store *hub.Store, platform apiClient) {
	pending, err := store.PendingRunnerDispatches(ctx, platform.base)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("Hub could not load Runner outbox", "error", err)
		}
	} else {
		for _, ref := range pending {
			if ctx.Err() != nil {
				return
			}
			if _, err := processRunnerDispatch(ctx, store, platform, ref); err != nil && ctx.Err() == nil {
				slog.Warn("Hub Runner outbox is waiting", "project", ref.Project, "request", ref.RequestID, "code", hub.PublicFault(err).Code)
			}
		}
	}
	work, err := store.AutomaticDispatchWork(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("Hub could not load automatic dispatch work", "error", err)
		}
		return
	}
	for _, job := range work {
		if ctx.Err() != nil {
			return
		}
		if job.Recovery || job.Target.BaseURL != platform.base {
			continue
		}
		step, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := automaticDispatchStep(step, store, platform, job)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("Hub automatic dispatch is waiting", "project", job.Input.Project, "request", job.Input.RequestID,
				"code", hub.PublicFault(err).Code)
		}
	}
}

func automaticDispatchStep(ctx context.Context, store *hub.Store, platform apiClient, job hub.AutomaticDispatchWork) error {
	ready, err := loopForgeRunnerReady(ctx, platform, job.Target)
	if err != nil || !ready {
		return err
	}
	current, err := store.ReserveAutomaticDispatch(ctx, job)
	if err != nil || current == nil {
		return err
	}
	_, err = processRunnerDispatch(ctx, store, platform, hub.RunnerDispatchRef{Project: job.Input.Project, RequestID: job.Input.RequestID})
	return err
}

func automaticDispatchCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("dispatch-auto", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub base URL")
	project := flags.String("project", "", "Hub project ID")
	binding := flags.String("binding", "", "Exact enabled binding ID")
	agent := flags.String("agent", "", "Active project Agent ID")
	action := flags.String("action", "status", "Read status, enable, or disable automatic dispatch")
	request := flags.String("request-id", "", "Stable request ID for this configuration change")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_OWNER_TOKEN")
	if token == "" {
		return errors.New("set MANTIS_OWNER_TOKEN to configure automatic dispatch")
	}
	client, err := newClient(*base, token)
	if err != nil {
		return err
	}
	var result hub.AutoDispatchPolicy
	switch *action {
	case "status":
		err = client.call(ctx, "GET", "/projects/"+url.PathEscape(*project)+"/dispatch-auto", nil, &result)
	case "enable", "disable":
		in := hub.AutoDispatchPolicy{Project: *project, BindingID: *binding, AgentID: *agent, Enabled: *action == "enable", RequestID: *request}
		err = client.call(ctx, "POST", "/dispatches/auto-policy", in, &result)
	default:
		return errors.New("use -action status, enable, or disable")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
