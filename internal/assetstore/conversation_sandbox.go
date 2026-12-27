// SPDX-License-Identifier: GPL-3.0-only

package assetstore

import (
	"context"
	"fmt"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

// LookupConversationSandbox validates an explicit choice in the execution
// catalog. An unreadable catalog cannot supply an alternate environment.
func LookupConversationSandbox(ctx context.Context, catalog SandboxLookup, projectID, id string) (domain.SandboxProfile, error) {
	profile, found, err := catalog.LookupWorkflowSandbox(ctx, strings.TrimSpace(id))
	if err != nil {
		return domain.SandboxProfile{}, apperr.New(apperr.Unavailable, "沙箱目录暂不可用")
	}
	if !found {
		profile = domain.SandboxProfile{}
	}
	if err := validateConversationSandbox(projectID, profile); err != nil {
		return domain.SandboxProfile{}, err
	}
	return profile, nil
}

func ConversationSandboxes(profiles []domain.SandboxProfile, projectID string) []domain.SandboxProfile {
	out := []domain.SandboxProfile{}
	for _, profile := range profiles {
		if validateConversationSandbox(projectID, profile) == nil {
			out = append(out, profile)
		}
	}
	return out
}

func validateConversationSandbox(projectID string, profile domain.SandboxProfile) error {
	if profile.ID == "" || !(profile.Shared || projectID != "" && profile.ProjectID == projectID) {
		if projectID == "" {
			return fmt.Errorf("请选择共享的沙箱配置")
		}
		return fmt.Errorf("请选择本项目或共享的沙箱配置")
	}
	switch profile.Driver {
	case domain.SandboxDriverDocker:
		if profile.Dockerfile == nil || strings.TrimSpace(profile.Dockerfile.Content) == "" {
			return fmt.Errorf("Docker 沙箱 %s 没有 Dockerfile，请联系项目 Owner 更新沙箱配置", profile.ID)
		}
	case domain.SandboxDriverNative, domain.SandboxDriverSeatbelt, domain.SandboxDriverBwrap:
	default:
		return fmt.Errorf("对话工作区只支持 Docker 或 native 沙箱")
	}
	return nil
}
