// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"path/filepath"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func prepareAssetRole(role domain.AgentDefinition) (domain.AgentDefinition, error) {
	if !validProjectID(role.ID) || strings.TrimSpace(role.Name) == "" || role.ProjectID != "" && !validProjectID(role.ProjectID) {
		return domain.AgentDefinition{}, apperr.New(apperr.Invalid, "invalid agent ID, name or project")
	}
	if role.Loop.Enabled {
		if role.Loop.MaxIterations < 1 || role.Loop.MaxIterations > 12 {
			return domain.AgentDefinition{}, apperr.New(apperr.Invalid, "agent loop maxIterations must be between 1 and 12")
		}
		if role.Loop.ExitCondition == "" {
			role.Loop.ExitCondition = "all_gates_pass"
		}
	}
	for _, output := range role.ArtifactOutputs {
		clean := filepath.Clean(strings.TrimSpace(output.Path))
		if output.Name == "" || clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return domain.AgentDefinition{}, apperr.Newf(apperr.Invalid, "invalid agent artifact contract %q", output.Name)
		}
	}
	for _, point := range role.Interventions {
		if point.ID == "" || point.Name == "" || !slices.Contains([]string{"before_execution", "after_execution", "before_publish", "on_failure"}, point.Stage) {
			return domain.AgentDefinition{}, apperr.Newf(apperr.Invalid, "invalid agent intervention point %q", point.ID)
		}
	}
	var err error
	role.Hooks, err = prepareAssetRoleHooks(role.Hooks)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	role.Rules = normalizeAssetRoleRefs(role.Rules, "rules/")
	role.Skills = normalizeAssetRoleRefs(role.Skills, "skills/")
	return role, nil
}

func normalizeAssetRoleRefs(refs []string, prefix string) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		out = append(out, strings.TrimSuffix(strings.TrimPrefix(ref, prefix), ".md"))
	}
	return out
}

func prepareAssetRoleHooks(input []domain.AgentHook) ([]domain.AgentHook, error) {
	hooks := slices.Clone(input)
	seen := make(map[string]bool, len(hooks))
	for i := range hooks {
		hook := &hooks[i]
		hook.ID, hook.Name = strings.TrimSpace(hook.ID), strings.TrimSpace(hook.Name)
		hook.Event, hook.Language, hook.Script = strings.TrimSpace(hook.Event), strings.ToLower(strings.TrimSpace(hook.Language)), strings.TrimSpace(hook.Script)
		if hook.ID == "" || hook.ID == "." || hook.ID == ".." || filepath.Base(hook.ID) != hook.ID || strings.ContainsAny(hook.ID, " \\/") || seen[hook.ID] {
			return nil, apperr.Newf(apperr.Invalid, "invalid or duplicate agent hook id %q", hook.ID)
		}
		seen[hook.ID] = true
		if hook.Name == "" || !slices.Contains([]string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}, hook.Event) {
			return nil, apperr.Newf(apperr.Invalid, "invalid agent hook %q", hook.ID)
		}
		if hook.Language != "shell" && hook.Language != "python" {
			return nil, apperr.Newf(apperr.Invalid, "agent hook %q has invalid language %q", hook.ID, hook.Language)
		}
		if hook.Script == "" {
			return nil, apperr.Newf(apperr.Invalid, "agent hook %q script is required", hook.ID)
		}
		if hook.TimeoutSec == 0 {
			hook.TimeoutSec = 10
		}
		if hook.TimeoutSec < 1 || hook.TimeoutSec > 600 {
			return nil, apperr.Newf(apperr.Invalid, "agent hook %q timeoutSec must be between 1 and 600", hook.ID)
		}
	}
	return hooks, nil
}
