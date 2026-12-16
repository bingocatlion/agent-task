// SPDX-License-Identifier: GPL-3.0-only

package runnerstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
)

var ErrInvalidRuntimePreference = errors.New("invalid Runner runtime preference")

// OwnedRuntimePreferenceWriter applies both selections while the caller still
// owns the registration. The result belongs to that same committed revision.
type OwnedRuntimePreferenceWriter interface {
	SetOwnedRunnerRuntimePreference(context.Context, string, int64, RuntimePreference, time.Time) (domain.Runner, error)
}

type RuntimePreference struct {
	Provider string `json:"provider"`
	Status   string `json:"status"`
	AuthMode string `json:"authMode"`
}

// Apply leaves the current heartbeat inventory intact. It only changes the
// server-managed selections of a provider that the Runner already reported.
func (p RuntimePreference) Apply(runner domain.Runner) (domain.Runner, error) {
	if p.Provider == "" || p.Status == "" && p.AuthMode == "" {
		return domain.Runner{}, ErrInvalidRuntimePreference
	}
	if p.Status != "" && p.Status != domain.RuntimeStatusOnline && p.Status != domain.RuntimeStatusDisabled {
		return domain.Runner{}, fmt.Errorf("invalid runtime status %q: %w", p.Status, ErrInvalidRuntimePreference)
	}
	if p.AuthMode != "" && p.AuthMode != domain.RuntimeAuthLocal && p.AuthMode != domain.RuntimeAuthPersonal {
		return domain.Runner{}, fmt.Errorf("invalid runtime auth mode %q: %w", p.AuthMode, ErrInvalidRuntimePreference)
	}
	if p.AuthMode == domain.RuntimeAuthLocal {
		if strings.EqualFold(p.Provider, "codebuddy") {
			return domain.Runner{}, fmt.Errorf("CodeBuddy 仅支持个人凭证: %w", ErrInvalidRuntimePreference)
		}
		if domain.IsAgentCLIKind(p.Provider) && !domain.SupportsRunnerLogin(p.Provider) {
			return domain.Runner{}, fmt.Errorf("%s 仅支持个人凭证: %w", p.Provider, ErrInvalidRuntimePreference)
		}
	}
	runtimes := slices.Clone(runner.Runtimes)
	found := false
	for i := range runtimes {
		if !strings.EqualFold(runtimes[i].Provider, p.Provider) {
			continue
		}
		found = true
		if p.Status != "" {
			runtimes[i].Status = p.Status
		}
		if p.AuthMode != "" {
			runtimes[i].AuthMode = p.AuthMode
		}
	}
	if !found {
		return domain.Runner{}, fmt.Errorf("runtime %q not found on runner %s: %w", p.Provider, runner.ID, ErrInvalidRuntimePreference)
	}
	runner.Runtimes = runtimes
	return runner, nil
}
