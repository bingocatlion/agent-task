// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"mantis.local/mantis/hub/storage"
)

type taskCreationTransportAuthKey struct{}

// WithTaskCreationTransportAuthentication groups concurrent transport reads.
// Each task mutation still checks authorization against its own pinned root.
func WithTaskCreationTransportAuthentication(ctx context.Context) context.Context {
	return context.WithValue(ctx, taskCreationTransportAuthKey{}, true)
}

const (
	transportAuthCohortLimit = 16
	transportAuthQueueLimit  = 64
	transportAuthGather      = time.Millisecond
	transportAuthTimeout     = 3 * time.Second
)

type transportAuthRequest struct {
	ctx  context.Context
	key  string
	done chan transportAuthResult
}

type transportAuthResult struct {
	actor   storage.RuntimeActor
	checked bool
	err     error
}

type transportAuthQueue struct {
	mu      sync.Mutex
	pending map[string][]transportAuthRequest
}

func (queue *transportAuthQueue) activeFor(tenant string) bool {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	// The entry remains present while the current cohort is in flight.
	_, active := queue.pending[tenant]
	return active
}

func (s *TenantStore) enqueueTransportAuthentication(ctx context.Context, tenant, credential string) (storage.RuntimeActor, bool, error) {
	call := transportAuthRequest{ctx: ctx, key: credentialKey(credential), done: make(chan transportAuthResult, 1)}
	queue := &s.taskAuth
	queue.mu.Lock()
	pending, running := queue.pending[tenant]
	if len(pending) >= transportAuthQueueLimit {
		queue.mu.Unlock()
		return s.authenticateAtStableHead(ctx, tenant, credential)
	}
	if queue.pending == nil {
		queue.pending = make(map[string][]transportAuthRequest)
	}
	queue.pending[tenant] = append(pending, call)
	queue.mu.Unlock()
	if !running {
		go s.drainTransportAuthentication(tenant)
	}
	select {
	case result := <-call.done:
		return result.actor, result.checked, result.err
	case <-ctx.Done():
		return storage.RuntimeActor{}, false, ctx.Err()
	}
}

func (s *TenantStore) drainTransportAuthentication(tenant string) {
	time.Sleep(transportAuthGather)
	queue := &s.taskAuth
	for {
		queue.mu.Lock()
		pending := queue.pending[tenant]
		if len(pending) == 0 {
			delete(queue.pending, tenant)
			queue.mu.Unlock()
			return
		}
		count := min(len(pending), transportAuthCohortLimit)
		calls := slices.Clone(pending[:count])
		clear(pending[:count])
		queue.pending[tenant] = pending[count:]
		queue.mu.Unlock()

		results := s.readTransportAuthCohort(tenant, calls)
		for i, call := range calls {
			call.done <- results[i]
		}
	}
}

func (s *TenantStore) readTransportAuthCohort(tenant string, calls []transportAuthRequest) []transportAuthResult {
	ctx, cancel := context.WithTimeout(context.Background(), transportAuthTimeout)
	defer cancel()
	results := make([]transportAuthResult, len(calls))
	view, checked, err := s.openTransportAuthView(ctx, tenant)
	if err == nil && checked {
		view.useTaskPaths = true
		keys := make([]string, 0, len(calls))
		for _, call := range calls {
			if call.ctx.Err() == nil {
				keys = append(keys, call.key)
			}
		}
		err = view.prefetchKeyPaths(ctx, keys, expandTransportAuthPaths)
		if err == nil {
			for i, call := range calls {
				if call.ctx.Err() != nil {
					continue
				}
				readCtx := taskCreationContext{Context: ctx, values: call.ctx}
				actor, _, authErr := resolveRuntimeActorKey(readCtx, view, "", call.key, true)
				results[i] = transportAuthResult{actor: actor, checked: true, err: authErr}
			}
			var current Snapshot
			current, err = s.Read(ctx, tenant)
			if err == nil && sameTenantHeadPosition(view.head, current.head) {
				return results
			}
		}
	}
	// A changed head, a collection fence or a failed speculative read must
	// fall back to each caller's existing pinned authorization path.
	clear(results)
	return results
}

func expandTransportAuthPaths(key string, body []byte) ([]string, error) {
	if !strings.HasPrefix(key, "credential/") {
		return nil, nil
	}
	var token runtimeCredential
	if json.Unmarshal(body, &token) != nil || !storage.ValidRuntimeIdentifier(token.Agent) {
		return nil, nil
	}
	paths := []string{"agent/" + token.Agent}
	if token.Agent != runtimeOwner {
		paths = append(paths, grantKey(token.Project, token.Agent))
	}
	return paths, nil
}
