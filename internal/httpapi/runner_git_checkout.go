// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

type nativeGitCheckoutAuthority interface {
	NativeGitCheckoutAuthorities(context.Context, domain.RunnerTask) (string, []string, error)
}

// resolveFixedRunnerGitCheckout adds the claim-time transport data to the
// response copy only. Neither the policy nor the decrypted token is queued.
func (h *runnersHandlers) resolveFixedRunnerGitCheckout(ctx context.Context, task *domain.RunnerTask, runner domain.Runner) error {
	invocation := task.Invocation
	if invocation == nil || (!invocation.VerifiedGitHTTPS && invocation.Repository == nil && len(invocation.Repositories) == 0) {
		return nil
	}
	if h.gitHTTPS == nil || !runner.SupportsVerifiedGitCheckout() {
		return errors.New("当前 Runner 或执行服务尚未启用受验证的 Git HTTPS 检出")
	}
	if task.RunnerID != runner.ID || task.LeaseOwner != runner.ID {
		return errors.New("任务执行机器与 Git HTTPS 领取租约不一致")
	}
	var authorities []string
	var projectID string
	var err error
	owner := invocation.GitHTTPUserID
	if h.nativeGitCheckout != nil {
		projectID, authorities, err = h.nativeGitCheckout.NativeGitCheckoutAuthorities(ctx, *task)
		if err == nil && !h.runnerProjectAccess().CanUseRunner(runner, projectID, owner) {
			err = errors.New("当前项目或执行机器的 Git HTTPS 授权已失效")
		}
	} else if h.engine != nil {
		authorities, err = h.engine.FixedGitCheckoutAuthorities(*task)
	} else {
		err = errors.New("执行服务缺少 Git HTTPS 领取授权")
	}
	if err != nil {
		return err
	}
	checkout, err := h.gitHTTPS.ResolveGitHTTPSCheckout(ctx, invocation.GitHTTPUserID, authorities)
	if err != nil {
		return errors.New("无法读取当前任务的 Git HTTPS 授权")
	}
	if projectID != "" && !h.runnerProjectAccess().CanUseRunner(runner, projectID, owner) {
		return errors.New("当前项目或执行机器的 Git HTTPS 授权已失效")
	}
	invocation.GitHTTPSOrigins = checkout.Origins
	invocation.GitHTTPCredentials = checkout.Credentials
	return nil
}
