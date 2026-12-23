// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
)

// Only the original registering account's exact host and platform are
// eligible. Public GitHub keeps its existing public-only API egress fallback.
func (r *GitHTTPSRepo) nativeMRHost(ctx context.Context, owner int64, host, platform string) (gitHTTPSCredentialRow, string, error) {
	var zero gitHTTPSCredentialRow
	if platform != domain.GitPlatformGitHub && platform != domain.GitPlatformGitLab {
		return zero, "", nil
	}
	authority, err := domain.HTTPSHostScope(host)
	if err != nil || authority != host {
		return zero, "", nil
	}
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return zero, "", err
	}
	policy, found, err := r.readGitHTTPSHost(ctx, host)
	public := host == "github.com" && platform == domain.GitPlatformGitHub
	if err != nil || !found && !public || found && policy.Platform != platform {
		return zero, "", err
	}
	apiRevision := ""
	if public {
		api, _, err := r.readGitHTTPSHost(ctx, "api.github.com")
		if err != nil {
			return zero, "", err
		}
		apiRevision = api.Revision
	}
	row, found, err := r.readGitCredential(ctx, owner, artifactDigest([]byte(host)))
	if err != nil || !found || row.value.Host != host || row.value.Platform != platform {
		return zero, "", err
	}
	return row, policy.Revision + "/" + apiRevision + "/" + row.version.String(), nil
}

func (r *GitHTTPSRepo) MRHostAuthorizationKey(ctx context.Context, owner int64, host, platform string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	_, key, err := r.nativeMRHost(ctx, owner, host, platform)
	return key, err
}

func (r *GitHTTPSRepo) MRHostCredential(ctx context.Context, owner int64, host, platform string) (domain.GitHTTPCredentialSecret, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, key, err := r.nativeMRHost(ctx, owner, host, platform)
	if err != nil || key == "" {
		return domain.GitHTTPCredentialSecret{}, false, err
	}
	token, err := r.keys.Open(row.box, row.aad())
	if err != nil || len(token) == 0 {
		return domain.GitHTTPCredentialSecret{}, false, gitcredentialstore.ErrStoreUnavailable
	}
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: row.value, Token: string(token)}, true, nil
}
