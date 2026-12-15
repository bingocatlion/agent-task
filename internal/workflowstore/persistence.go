// SPDX-License-Identifier: GPL-3.0-only

package workflowstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

// Lookups validates workflow references against the configured execution catalogs.
// The built-in platform sandbox is also available without a catalog entry.
type Lookups struct {
	Sandbox             func(context.Context, string) (domain.SandboxProfile, bool, error)
	NotificationBinding func(context.Context, string, []domain.NotificationBinding) error
	AgentScopes         func(context.Context, domain.WorkflowDefinition) error
	CredentialBindings  func(context.Context, domain.WorkflowDefinition) error
}

func ValidateForPersistence(ctx context.Context, wf domain.WorkflowDefinition, lookups Lookups) error {
	if strings.TrimSpace(wf.ID) == "" || strings.TrimSpace(wf.Name) == "" {
		return errors.New("workflow id and name are required")
	}
	if err := ValidateDefinition(wf); err != nil {
		return err
	}
	if lookups.AgentScopes != nil {
		if err := lookups.AgentScopes(ctx, wf); err != nil {
			return err
		}
	}
	if !wf.AutoSelectSandbox {
		profile, err := resolveWorkflowSandbox(ctx, wf.SandboxProfileID, lookups)
		if err != nil {
			return err
		}
		if !profile.Shared {
			if wf.Generic || wf.Shared {
				return errors.New("共享 LOOP 只能使用已共享的沙箱")
			}
			if profile.ProjectID != "" && profile.ProjectID != wf.ProjectID {
				return errors.New("沙箱不属于当前项目且尚未共享")
			}
		}
	}
	if len(wf.ProjectCredentialIDs) > 0 {
		if wf.Generic || strings.TrimSpace(wf.ProjectID) == "" {
			return errors.New("请复制通用模板到当前项目后绑定项目凭据")
		}
		if lookups.CredentialBindings == nil {
			return errors.New("项目凭据存储未配置")
		}
		if err := lookups.CredentialBindings(ctx, wf); err != nil {
			return err
		}
	}
	var checkBindings func(string, []domain.NotificationBinding) error
	if lookups.NotificationBinding != nil {
		checkBindings = func(projectID string, bindings []domain.NotificationBinding) error {
			return lookups.NotificationBinding(ctx, projectID, bindings)
		}
	}
	return ValidateNotifications(wf, checkBindings)
}

func resolveWorkflowSandbox(ctx context.Context, id string, lookups Lookups) (domain.SandboxProfile, error) {
	id = strings.TrimSpace(id)
	if lookups.Sandbox != nil {
		profile, found, err := lookups.Sandbox(ctx, id)
		if err != nil {
			return domain.SandboxProfile{}, err
		}
		if found {
			if profile.ID != id && !(strings.EqualFold(id, DefaultSandboxProfileID) && profile.ID == DefaultSandboxProfileID) {
				return domain.SandboxProfile{}, errors.New("sandbox catalog returned a different profile")
			}
			return profile, nil
		}
	}
	if strings.EqualFold(id, DefaultSandboxProfileID) {
		return assetstore.GenericDockerSandbox(), nil
	}
	return domain.SandboxProfile{}, fmt.Errorf("sandbox profile %q not found in the configured catalog", id)
}
