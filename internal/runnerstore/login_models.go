// SPDX-License-Identifier: GPL-3.0-only

package runnerstore

import (
	"context"
	"errors"
	"maps"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

var ErrRunnerLocalLoginRequired = errors.New("runner account login is disabled")

// OwnedLoginModelWriter replaces only the requested provider's catalog on the
// current registration while the authenticated owner may use account login.
type OwnedLoginModelWriter interface {
	SetOwnedRunnerLoginModels(context.Context, string, int64, string, []domain.CLIModel) (domain.Runner, error)
}

func HasSeparateLoginModels(provider string) bool {
	return provider == "codex" || provider == "claude-code"
}

func NormalizeLoginModels(provider string, models []domain.CLIModel) ([]domain.CLIModel, error) {
	if !HasSeparateLoginModels(provider) {
		return nil, apperr.New(apperr.Invalid, "请提供 Codex 或 Claude Code 的账号模型目录")
	}
	normalized, err := domain.NormalizeCLIModels(models)
	if err != nil {
		return nil, apperr.New(apperr.Invalid, err.Error())
	}
	return normalized, nil
}

// ReplaceLoginModels preserves other catalogs and does not mutate the input.
func ReplaceLoginModels(current map[string][]domain.CLIModel, provider string, models []domain.CLIModel) map[string][]domain.CLIModel {
	catalogs := maps.Clone(current)
	if len(models) == 0 {
		delete(catalogs, provider)
	} else {
		if catalogs == nil {
			catalogs = make(map[string][]domain.CLIModel)
		}
		catalogs[provider] = models
	}
	return catalogs
}
