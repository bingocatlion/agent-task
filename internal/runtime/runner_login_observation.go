package runtime

import (
	"context"
	"errors"
	"net"
	"time"

	"agentflow/internal/domain"
)

// RunnerLoginRefreshEvent carries only a relay phase and an issuer HTTP status.
const RunnerLoginRefreshEvent = "runner.login.refresh"

type runnerLoginObservation struct {
	outcome string
	status  int
}

type runnerLoginObserver struct {
	sink EventSink
	seen map[runnerLoginObservation]bool
}

// ObserveCodexRunnerLogin attaches a task's event sink to its own refresh
// relay while a bound Codex process runs. Each distinct outcome is reported
// once, with a fixed upper bound per task.
func ObserveCodexRunnerLogin(command CommandSpec, sink EventSink) func() {
	lease := command.runnerLogin
	if lease == nil || lease.source.provider != "codex" || sink == nil {
		return func() {}
	}
	lease.observerMu.Lock()
	if lease.observer != nil || lease.closed.Load() {
		lease.observerMu.Unlock()
		return func() {}
	}
	observer := &runnerLoginObserver{sink: sink, seen: make(map[runnerLoginObservation]bool)}
	lease.observer = observer
	lease.observerMu.Unlock()
	lease.observeRefresh("ready", 0)
	return func() {
		lease.observerMu.Lock()
		if lease.observer == observer {
			lease.observer = nil
		}
		lease.observerMu.Unlock()
	}
}

func (l *runnerLoginLease) observeRefresh(outcome string, status int) {
	l.observerMu.Lock()
	defer l.observerMu.Unlock()
	entry := runnerLoginObservation{outcome: outcome, status: status}
	if l.observer == nil || l.observer.seen[entry] || len(l.observer.seen) >= 16 {
		return
	}
	l.observer.seen[entry] = true
	attrs := map[string]any{"outcome": outcome}
	if status >= 100 && status <= 599 {
		attrs["httpStatus"] = status
	}
	l.observer.sink(domain.TelemetryEvent{Category: "process", Name: RunnerLoginRefreshEvent, Phase: "progress",
		Timestamp: time.Now().UTC(), Attributes: attrs})
}

type runnerLoginObservationKey struct{}

func observeRunnerLoginIssuer(ctx context.Context, outcome string, status int) {
	if observe, ok := ctx.Value(runnerLoginObservationKey{}).(func(string, int)); ok {
		observe(outcome, status)
	}
}

func observeRunnerLoginTransport(ctx context.Context, err error) {
	var networkErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkErr) && networkErr.Timeout() {
		observeRunnerLoginIssuer(ctx, "transport_deadline", 0)
		return
	}
	observeRunnerLoginIssuer(ctx, "transport_failure", 0)
}
