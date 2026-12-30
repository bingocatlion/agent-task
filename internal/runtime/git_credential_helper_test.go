package runtime

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestGitCredentialHelperAsksTheSessionGateway(t *testing.T) {
	var asked []map[string]string
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rpc struct {
			Method string            `json:"method"`
			Params map[string]string `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&rpc)
		if rpc.Method != gitCredentialMethod {
			http.Error(w, "unexpected method", http.StatusBadRequest)
			return
		}
		asked = append(asked, rpc.Params)
		result := map[string]any{}
		if rpc.Params["host"] == "gitlab.example.org:8443" {
			result = map[string]any{"username": "oauth2", "password": "glpat-secret", "password_expiry_utc": 1900000000}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
	}))
	defer gateway.Close()
	t.Setenv(SessionGatewayEnv, gateway.URL+"/internal/agent-tools/token/mcp")

	run := func(op, input string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := gitCredentialMain([]string{op}, strings.NewReader(input), &out, &errOut)
		return code, out.String(), errOut.String()
	}
	code, out, _ := run("get", "protocol=https\nhost=gitlab.example.org:8443\npath=group/app.git\n\n")
	if code != 0 || out != "username=oauth2\npassword=glpat-secret\npassword_expiry_utc=1900000000\n" {
		t.Fatalf("get = %d %q", code, out)
	}
	if asked[0]["caller"] != "git" || asked[0]["protocol"] != "https" {
		t.Fatalf("gateway params = %v", asked[0])
	}
	if code, out, _ := run("get", "protocol=https\nhost=unknown.example.org\n\n"); code != 0 || out != "" {
		t.Fatalf("a host without a credential must produce no output: %d %q", code, out)
	}
	before := len(asked)
	for _, input := range []string{"protocol=http\nhost=gitlab.example.org:8443\n\n", "protocol=https\n\n"} {
		if code, out, _ := run("get", input); code != 0 || out != "" {
			t.Fatalf("get %q = %d %q", input, code, out)
		}
	}
	for _, op := range []string{"store", "erase"} {
		if code, out, _ := run(op, "protocol=https\nhost=gitlab.example.org:8443\nusername=u\npassword=p\n\n"); code != 0 || out != "" {
			t.Fatalf("%s must be a no-op: %d %q", op, code, out)
		}
	}
	if len(asked) != before {
		t.Fatal("plain HTTP, hostless, store and erase requests must not reach the gateway")
	}

	gateway.Close()
	if code, out, errOut := run("get", "protocol=https\nhost=gitlab.example.org:8443\n\n"); code != 0 || out != "" || !strings.Contains(errOut, "unreachable") {
		t.Fatalf("an ended turn must fail quietly for Git: %d %q %q", code, out, errOut)
	}
	t.Setenv(SessionGatewayEnv, "")
	if code, out, _ := run("get", "protocol=https\nhost=gitlab.example.org:8443\n\n"); code != 0 || out != "" {
		t.Fatalf("outside a turn: %d %q", code, out)
	}
}

func TestCLIShimHost(t *testing.T) {
	env := map[string]string{}
	getenv := func(key string) string { return env[key] }
	origin := ""
	remote := func() string { return origin }
	cases := []struct {
		name, origin string
		env          map[string]string
		args         []string
		want         string
	}{
		{name: "gh", want: "github.com"},
		{name: "glab", want: "gitlab.com"},
		{name: "gh", origin: "https://ghe.example.com/org/app.git", want: "ghe.example.com"},
		{name: "glab", origin: "git@gitlab.example.org:group/app.git", want: "gitlab.example.org"},
		{name: "glab", origin: "https://gitlab.example.org:8443/group/app.git", want: "gitlab.example.org:8443"},
		{name: "glab", origin: "https://[FD00:0:0::2]:8443/group/app.git", want: "[fd00::2]:8443"},
		{name: "glab", args: []string{"mr", "list", "--repo", "[FD00:0:0::2]:8443/group/app"}, want: "[fd00::2]:8443"},
		{name: "gh", env: map[string]string{"GH_HOST": "GHE.example.com"}, origin: "https://github.com/o/r", want: "ghe.example.com"},
		{name: "glab", env: map[string]string{"GITLAB_HOST": "https://gitlab.example.org"}, want: "gitlab.example.org"},
		{name: "glab", env: map[string]string{"GL_HOST": "gl.example.org"}, want: "gl.example.org"},
		{name: "gh", args: []string{"api", "--hostname", "ghe.example.com", "user"}, want: "ghe.example.com"},
		{name: "gh", args: []string{"api", "--hostname=ghe.example.com"}, want: "ghe.example.com"},
		{name: "gh", args: []string{"pr", "list", "-R", "ghe.example.com/org/app"}, origin: "https://github.com/o/r", want: "ghe.example.com"},
		{name: "gh", args: []string{"pr", "list", "--repo", "org/app"}, origin: "https://ghe.example.com/o/r", want: "ghe.example.com"},
		{name: "glab", args: []string{"mr", "list", "--repo", "https://gitlab.example.org/group/app"}, want: "gitlab.example.org"},
		{name: "gh", args: []string{"--", "--hostname", "evil.example.net"}, want: "github.com"},
	}
	for _, c := range cases {
		env, origin = c.env, c.origin
		if env == nil {
			env = map[string]string{}
		}
		if got := cliShimHost(c.name, c.args, getenv, remote); got != c.want {
			t.Errorf("%s %v (origin %q, env %v) = %q, want %q", c.name, c.args, c.origin, c.env, got, c.want)
		}
	}
}

func TestCLIShimEnv(t *testing.T) {
	base := []string{"PATH=/bin", "GH_TOKEN=stale", "GITLAB_TOKEN=stale"}
	has := func(env []string, kv string) bool { return slices.Contains(env, kv) }
	env := cliShimEnv("gh", "github.com", "tok", base)
	if !has(env, "GH_TOKEN=tok") || has(env, "GH_TOKEN=stale") || !has(env, "PATH=/bin") {
		t.Fatalf("gh github.com env = %v", env)
	}
	env = cliShimEnv("gh", "ghe.example.com", "tok", base)
	if !has(env, "GH_ENTERPRISE_TOKEN=tok") || !has(env, "GH_HOST=ghe.example.com") {
		t.Fatalf("gh enterprise env = %v", env)
	}
	env = cliShimEnv("glab", "gitlab.example.org:8443", "tok", base)
	if !has(env, "GITLAB_TOKEN=tok") || !has(env, "GITLAB_HOST=https://gitlab.example.org:8443") || has(env, "GITLAB_TOKEN=stale") {
		t.Fatalf("glab env = %v", env)
	}
}

func TestLookPathSkippingIgnoresTheShimDirectory(t *testing.T) {
	shims, tools := t.TempDir(), t.TempDir()
	for _, dir := range []string{shims, tools} {
		if err := os.WriteFile(filepath.Join(dir, "gh"), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	got, err := lookPathSkipping("gh", shims, shims+string(os.PathListSeparator)+tools)
	if err != nil || got != filepath.Join(tools, "gh") {
		t.Fatalf("lookPathSkipping = %q, %v", got, err)
	}
	if _, err := lookPathSkipping("gh", shims, shims); err == nil {
		t.Fatal("the shim directory alone must not satisfy the lookup")
	}
}

func TestGitCLIShimInjectsOnlyTheRequestedHostCredential(t *testing.T) {
	const host = "git.fixture.test"
	var lookups atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		var rpc struct {
			Method string            `json:"method"`
			Params map[string]string `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&rpc); err != nil || rpc.Method != gitCredentialMethod ||
			rpc.Params["host"] != host || rpc.Params["caller"] != "gh" || rpc.Params["protocol"] != "https" {
			t.Errorf("unexpected shim credential request: method=%q params=%v err=%v", rpc.Method, rpc.Params, err)
			http.Error(w, "invalid credential scope", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": gitCredentialReply{Username: "fixture", Password: "scoped-test-token"}})
	}))
	t.Cleanup(gateway.Close)
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	t.Setenv(SessionGatewayEnv, gateway.URL)
	t.Setenv("GH_HOST", "")
	args := []string{"gh", "--hostname", host, "api", "repos/project/repository"}
	if code := cliShimMain(nil); code != 2 {
		t.Fatalf("missing provider exit = %d", code)
	}
	if code := cliShimMain(args); code != 127 || lookups.Load() != 0 {
		t.Fatalf("missing executable exit = %d, credential requests = %d", code, lookups.Load())
	}
	executable := filepath.Join(bin, "gh")
	if err := os.WriteFile(executable, []byte("invalid executable fixture"), 0o700); err != nil {
		t.Fatal(err)
	}
	if code := cliShimMain(args); code != 126 || lookups.Load() != 1 {
		t.Fatalf("unusable executable exit = %d, credential requests = %d", code, lookups.Load())
	}
	// Run through Exec in a child process. The fixture CLI can exercise
	// argument and token forwarding without receiving any real credentials.
	script := `#!/bin/sh
set -eu
test "$GH_HOST" = git.fixture.test
test "$GH_ENTERPRISE_TOKEN" = scoped-test-token
test -z "${GH_TOKEN:-}"
test "$*" = '--hostname git.fixture.test api repos/project/repository'
printf '%s\n' scope-ok
`
	if err := os.WriteFile(executable, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	testBinary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// Some Go test binaries are symlinks; preserve their path since the
	// shim uses the executable's directory to skip its own launcher.
	cmd := exec.CommandContext(t.Context(), testBinary, "-test.run=^TestGitCLIShimChildProcess$", "--")
	cmd.Args = append(cmd.Args, args...)
	cmd.Env = []string{"PATH=" + bin, "HOME=" + t.TempDir(), SessionGatewayEnv + "=" + gateway.URL,
		"GH_ENTERPRISE_TOKEN=inherited-test-token", "AGENTFLOW_TEST_GIT_CLI_SHIM=1"}
	output, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(output)) != "scope-ok" || lookups.Load() != 2 {
		t.Fatalf("scoped CLI invocation failed: output=%q error=%v credential requests=%d", output, err, lookups.Load())
	}
}

func TestGitCLIShimChildProcess(t *testing.T) {
	if os.Getenv("AGENTFLOW_TEST_GIT_CLI_SHIM") != "1" {
		return
	}
	i := slices.Index(os.Args, "--")
	if i < 0 || i+1 >= len(os.Args) {
		t.Fatal("expected fixture CLI arguments")
	}
	if code := cliShimMain(os.Args[i+1:]); code != 0 {
		t.Fatalf("fixture CLI failed with %d", code)
	}
}
