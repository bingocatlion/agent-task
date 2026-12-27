// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
)

const familyTaskPath = "/runners/family-tasks/"

type familyTaskRequestKey struct{}

type familyTaskExecution struct {
	request runnertaskstore.FamilyClaim
	mu      sync.Mutex
	until   time.Time
}

func withFamilyTaskRequest(ctx context.Context, request runnertaskstore.FamilyClaim) context.Context {
	return context.WithValue(ctx, familyTaskRequestKey{}, request)
}

func setFamilyTaskRequest(req *http.Request) {
	if scope, ok := req.Context().Value(familyTaskRequestKey{}).(runnertaskstore.FamilyClaim); ok {
		req.Header.Set(domain.RunnerFamilyRootHeader, scope.RootID)
		req.Header.Set(domain.RunnerFamilyGenerationHeader, strconv.Itoa(scope.Generation))
		req.Header.Set(domain.RunnerFamilyOperationHeader, scope.Operation)
	}
}

func (c *Client) pendingFamilyTask() bool {
	c.familyClaimMu.Lock()
	defer c.familyClaimMu.Unlock()
	return c.familyPending.TaskID != ""
}

// claimFamily retries the exact offer after a lost response. Keep the
// operation until there is a definitive result, even if the current poll
// times out and the next iteration uses a fresh context.
func (c *Client) claimFamily(ctx context.Context, offer runnertaskstore.FamilyOffer) (*domain.RunnerTask, bool, error) {
	c.familyClaimMu.Lock()
	defer c.familyClaimMu.Unlock()
	if c.familyPending.TaskID == "" {
		if offer.TaskID == "" {
			return nil, false, nil
		}
		if offer.RootID == "" || offer.Generation < 1 {
			return nil, false, errors.New("invalid Runner family offer")
		}
		var bytes [16]byte
		if _, err := rand.Read(bytes[:]); err != nil {
			return nil, false, err
		}
		c.familyPending = runnertaskstore.FamilyClaim{FamilyOffer: offer, Operation: hex.EncodeToString(bytes[:])}
	}
	claim := c.familyPending
	var task domain.RunnerTask
	err := retryTaskTransfer(ctx, func() error {
		var out struct {
			Task domain.RunnerTask `json:"task"`
		}
		err := c.do(withFamilyTaskRequest(ctx, claim), http.MethodPost, familyTaskPath+url.PathEscape(claim.TaskID)+"/claim", nil, &out)
		if err != nil {
			return err
		}
		if out.Task.ID != claim.TaskID || out.Task.Status != domain.RunnerTaskLeased ||
			out.Task.Attempt != 1 || out.Task.LeaseUntil == nil || out.Task.Invocation == nil {
			return errors.New("invalid Runner family claim response")
		}
		task = out.Task
		return nil
	})
	if err != nil {
		var response *runnerHTTPError
		if errors.Is(err, ErrTaskLeaseLost) || errors.Is(err, ErrUnauthorized) ||
			errors.As(err, &response) && response.status < 500 && response.status != http.StatusTooManyRequests && response.status != http.StatusRequestTimeout {
			c.familyPending = runnertaskstore.FamilyClaim{}
		}
		if errors.Is(err, ErrTaskLeaseLost) {
			return nil, false, nil
		}
		return nil, false, err
	}
	c.familyPending = runnertaskstore.FamilyClaim{}
	c.familyExecutions.Store(task.ID, &familyTaskExecution{request: claim, until: *task.LeaseUntil})
	return &task, true, nil
}

func (c *Client) familyExecution(taskID string) *familyTaskExecution {
	if state, ok := c.familyExecutions.Load(taskID); ok {
		return state.(*familyTaskExecution)
	}
	return nil
}

func (c *Client) taskEndpoint(ctx context.Context, taskID, action string) (context.Context, string) {
	if family := c.familyExecution(taskID); family != nil {
		return withFamilyTaskRequest(ctx, family.request), familyTaskPath + url.PathEscape(taskID) + "/" + action
	}
	return ctx, "/runners/tasks/" + url.PathEscape(taskID) + "/" + action
}

func (c *Client) renewFamilyLease(ctx context.Context, taskID string, state *familyTaskExecution) (*RenewResponse, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	ctx = withFamilyTaskRequest(ctx, state.request)
	var out RenewResponse
	err := c.do(ctx, http.MethodPost, familyTaskPath+url.PathEscape(taskID)+"/renew", map[string]time.Time{"previous": state.until}, &out)
	if err != nil {
		return nil, err
	}
	if out.LeaseUntil.IsZero() || out.LeaseUntil.Before(state.until) {
		return nil, fmt.Errorf("invalid lease deadline for Runner family task %s", taskID)
	}
	state.until = out.LeaseUntil
	return &out, nil
}
