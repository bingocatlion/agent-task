// SPDX-License-Identifier: GPL-3.0-only

package gitwork

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os/exec"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitegress"
	"agentflow/internal/procwatch"
)

type verifiedCheckoutKey struct{}

// WithVerifiedCheckoutEnvironment isolates Git commands run against a fixed
// checkout from the Runner shell's Git and proxy overrides.
func WithVerifiedCheckoutEnvironment(ctx context.Context) context.Context {
	return context.WithValue(ctx, verifiedCheckoutKey{}, true)
}

// CloneVerifiedHTTPS clones to a fresh directory, authenticating only the
// validated origin and pinned addresses. It deliberately postpones checkout
// until after Git has exited and released its command-scoped credentials.
func CloneVerifiedHTTPS(ctx context.Context, workspace, remote, branch string, approved []string, credential HTTPCredential, watch procwatch.Options) error {
	canonical, _, err := GitHTTPRepositoryURL(remote)
	endpoint, ok := GitHTTPRemoteEndpoint(canonical)
	if err != nil || !ok || endpoint.Scheme != "https" || canonical != remote || !domain.ValidNewWorkBranchName(branch) || HasWorkspaceExecutor(ctx) {
		return errors.New("invalid verified HTTPS clone target or base branch")
	}
	addresses, err := gitegress.ResolveCheckoutHTTPS(ctx, endpoint, approved)
	if err != nil {
		return err
	}
	args := []string{"-c", "http.followRedirects=false", "-c", "http.sslVerify=true", "-c", "http.proxy=", "-c", "core.hooksPath=/dev/null"}
	if _, err := netip.ParseAddr(endpoint.Hostname()); err != nil {
		// Git accepts unknown configuration keys. Check that this build
		// understands DNS overrides before relying on the egress fence.
		cmd := exec.CommandContext(ctx, "git", "help", "--config")
		cmd.Env = Env("")
		known, err := cmd.Output()
		if err != nil || !strings.Contains(strings.ToLower(string(known)), "http.curloptresolve\n") {
			return errors.New("installed Git does not support HTTPS checkout DNS overrides")
		}
		pins := make([]string, 0, len(addresses))
		for _, ip := range addresses {
			value := ip.String()
			if ip.Is6() {
				value = "[" + value + "]"
			}
			pins = append(pins, value)
		}
		args = append(args, "-c", "http.curloptResolve="+endpoint.Hostname()+":"+endpoint.Port()+":"+strings.Join(pins, ","))
	}
	args = append(args, "clone", "--progress", "--no-checkout", "--no-tags", "--single-branch", "--no-recurse-submodules",
		"--template=", "--branch", branch, "--", remote, ".")
	ctx = WithVerifiedCheckoutEnvironment(ctx)
	ctx = WithHTTPCredentials(ctx, map[string]HTTPCredential{endpoint.Scope(): credential})
	if _, err := Watch(ctx, workspace, watch, args...); err != nil {
		return fmt.Errorf("git clone %s: %w", remote, err)
	}
	return nil
}

func verifiedCheckoutEnvironment(ctx context.Context, env []string) []string {
	if enabled, _ := ctx.Value(verifiedCheckoutKey{}).(bool); !enabled {
		return env
	}
	// Ignore inherited verification, proxy and tracing options even if the
	// Runner was launched from a diagnostic shell.
	out := env[:0]
	for _, assignment := range env {
		name, _, _ := strings.Cut(assignment, "=")
		name = strings.ToUpper(name)
		switch name {
		case "GIT_SSL_NO_VERIFY", "GIT_SSL_CERT", "GIT_SSL_KEY", "GIT_CURL_VERBOSE", "GIT_CONFIG", "GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE",
			"GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_TEMPLATE_DIR":
			continue
		}
		if strings.HasSuffix(name, "_PROXY") || strings.HasPrefix(name, "GIT_TRACE") {
			continue
		}
		out = append(out, assignment)
	}
	return WithEnvValue(out, "GIT_ALLOW_PROTOCOL", "https")
}
