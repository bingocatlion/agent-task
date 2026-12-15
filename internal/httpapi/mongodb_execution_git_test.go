// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
)

const (
	privateExecutionGitBase = "review-base"
	privateExecutionGitUser = "checkout-fixture"
	executionBinaryProof    = "mongodb-execution-binary-proof"
)

type privateExecutionGit struct {
	address, authority, remote string
	caPath, token, commit      string
	uploads                    *atomic.Int32
}

func startPrivateExecutionGit(t *testing.T, ctx context.Context, root string) privateExecutionGit {
	t.Helper()
	source := filepath.Join(root, "fixture-source")
	origin := filepath.Join(root, "fixture-origin")
	for _, dir := range []string{source, origin} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-c", "user.name=Git fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgSign=false"}, args...)...)
		cmd.Dir = source
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("prepare Git fixture %v: %v\n%s", args, err, output)
		}
		return strings.TrimSpace(string(output))
	}
	git("init", "--initial-branch=main")
	writeProof := func(content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(source, "proof.txt"), []byte(content+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		git("add", "proof.txt")
		git("commit", "-m", "Add fixture proof")
	}
	writeProof("the default HEAD is not the project base branch")
	git("checkout", "-b", privateExecutionGitBase)
	writeProof(executionBinaryProof)
	commit := git("rev-parse", "HEAD")
	git("checkout", "main")
	git("clone", "--bare", "--no-local", source, filepath.Join(origin, "code.git"))

	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	backend := &cgi.Handler{Path: gitPath, Args: []string{"http-backend"}, Dir: origin,
		Env: []string{"GIT_PROJECT_ROOT=" + origin, "GIT_HTTP_EXPORT_ALL=1"}}
	token := rand.Text()
	uploads := &atomic.Int32{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		discovery := r.Method == http.MethodGet && r.URL.Path == "/code.git/info/refs" && r.URL.RawQuery == "service=git-upload-pack"
		upload := r.Method == http.MethodPost && r.URL.Path == "/code.git/git-upload-pack" && r.URL.RawQuery == ""
		if !discovery && !upload {
			http.NotFound(w, r)
			return
		}
		username, password, ok := r.BasicAuth()
		if !ok || username != privateExecutionGitUser || password != token {
			w.Header().Set("WWW-Authenticate", `Basic realm="Private checkout fixture"`)
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		if upload {
			uploads.Add(1)
		}
		backend.ServeHTTP(w, r)
	}))
	host, address := privateExecutionGitAddress(t, ctx)
	listener, err := net.Listen("tcp4", net.JoinHostPort(address, "0"))
	if err != nil {
		t.Fatal(err)
	}
	_ = server.Listener.Close()
	server.Listener = listener
	cert, caPath := privateExecutionGitCertificate(t, root, host)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)
	authority := net.JoinHostPort(host, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	return privateExecutionGit{address: address, authority: authority, remote: "https://" + authority + "/code.git",
		caPath: caPath, token: token, commit: commit, uploads: uploads}
}

// Use a routable private address to exercise the admin address-pinning
// contract. Only the authenticated fixture repository is served on this port.
func privateExecutionGitAddress(t *testing.T, ctx context.Context) (string, string) {
	t.Helper()
	host := os.Getenv("MANTIS_TEST_GIT_HOST")
	if host == "" {
		var err error
		host, err = os.Hostname()
		if err != nil {
			t.Fatal(err)
		}
	}
	host = strings.ToLower(host)
	resolved, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
	if err != nil {
		t.Fatalf("resolve local Git fixture hostname %q: %v", host, err)
	}
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, address := range addresses {
		prefix, err := netip.ParsePrefix(address.String())
		if err != nil || !prefix.Addr().IsPrivate() {
			continue
		}
		for _, ip := range resolved {
			if ip.Unmap() == prefix.Addr() {
				return host, ip.String()
			}
		}
	}
	t.Fatalf("set MANTIS_TEST_GIT_HOST to a local hostname resolving to a private IPv4 interface, got %q", host)
	return "", ""
}

func privateExecutionGitCertificate(t *testing.T, root, host string) (tls.Certificate, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Private Git fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), DNSNames: []string{host},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certificate, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(root, "private-git-fixture-ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{certificate}, PrivateKey: key}, caPath
}

func (g privateExecutionGit) assertCheckout(t *testing.T, run domain.Run, output string) {
	t.Helper()
	if g.uploads.Load() == 0 || len(run.Repositories) != 1 {
		t.Fatal("the authenticated origin did not serve a pack or the run did not retain the checkout")
	}
	repository := run.Repositories[0]
	if repository.CloneURL != g.remote || repository.BaseBranch != privateExecutionGitBase ||
		!strings.HasPrefix(repository.WorkBranch, "feature/mantis-") || !strings.Contains(output, g.commit+"\n"+repository.WorkBranch+"\n"+executionBinaryProof) {
		t.Fatalf("the Runner did not report the approved source commit on the recorded local branch: %s", output)
	}
	t.Logf("verified private HTTPS checkout commit=%s branch=%s authorized_uploads=%d", g.commit, repository.WorkBranch, g.uploads.Load())
}
