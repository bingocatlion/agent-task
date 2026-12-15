// SPDX-License-Identifier: GPL-3.0-only

package gitwork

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
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/gitegress"
	"agentflow/internal/procwatch"
)

func TestVerifiedGitCheckoutRefusesRedirectsAndUnverifiedTLS(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("requires Git")
	}
	t.Setenv(gitegress.AllowCIDRsEnv, "")
	t.Setenv("GIT_SSL_NO_VERIFY", "true")
	var contacted, redirected atomic.Int32
	fixture := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/redirected.git/") {
			redirected.Add(1)
			http.Error(w, "unexpected redirect", http.StatusForbidden)
			return
		}
		contacted.Add(1)
		http.Redirect(w, r, "/redirected.git/info/refs?service=git-upload-pack", http.StatusFound)
	}))
	fixture.TLS = &tls.Config{Certificates: []tls.Certificate{checkoutTestLocalTLS(t)}}
	fixture.StartTLS()
	defer fixture.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, port, err := net.SplitHostPort(fixture.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	remote := "https://localhost:" + port + "/source.git"
	approved := []string{"127.0.0.1"}
	watch := procwatch.Options{Timeout: 5 * time.Second}

	if err := CloneVerifiedHTTPS(ctx, t.TempDir(), remote, "main", nil, HTTPCredential{}, watch); err == nil || contacted.Load() != 0 {
		t.Fatalf("private address without authorization contacted the origin: %v", err)
	}
	if err := CloneVerifiedHTTPS(ctx, t.TempDir(), remote, "main", approved, HTTPCredential{}, watch); err == nil || contacted.Load() != 0 {
		t.Fatalf("inherited verification override admitted an untrusted TLS certificate: %v", err)
	}
	ca := filepath.Join(t.TempDir(), "fixture.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fixture.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_SSL_CAINFO", ca)
	if err := CloneVerifiedHTTPS(ctx, t.TempDir(), remote, "main", approved, HTTPCredential{}, watch); err == nil || contacted.Load() == 0 || redirected.Load() != 0 {
		t.Fatalf("verified checkout followed a redirect or failed before reaching the trusted origin: %v", err)
	}
}

func checkoutTestLocalTLS(t *testing.T) tls.Certificate {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost", Organization: []string{"Mantis Checkout Tests"}}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &private.PublicKey, private)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: private}
}
