package gitegress

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"agentflow/internal/domain"
)

func TestResolveCheckoutHTTPSFiltersDNSAddressesThroughOriginPolicy(t *testing.T) {
	t.Setenv(AllowCIDRsEnv, "")
	endpoint, err := domain.ParseGitHTTPEndpoint("https://localhost:9443")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveCheckoutHTTPS(context.Background(), endpoint, nil); !errors.Is(err, ErrNonPublicAddress) {
		t.Fatalf("default policy admitted a private DNS result: %v", err)
	}
	t.Setenv(AllowCIDRsEnv, "127.0.0.1/32, ::1/128")
	if _, err := ResolveCheckoutHTTPS(context.Background(), endpoint, []string{"192.0.2.51"}); !errors.Is(err, ErrHTTPSAddressChanged) {
		t.Fatalf("general allow list overrode an explicit origin: %v", err)
	}
	addresses, err := ResolveCheckoutHTTPS(context.Background(), endpoint, []string{"127.0.0.1"})
	if err != nil || len(addresses) != 1 || addresses[0] != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("pinned DNS results do not match the approved IPv4 address: %v %v", addresses, err)
	}
}

func TestClientRefusesNonPublicAddressesUnlessAllowed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/target", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	t.Setenv(AllowCIDRsEnv, "")
	if res, err := Client(nil).Get(srv.URL); err == nil {
		res.Body.Close()
		t.Fatal("loopback must be refused without an allow list")
	}

	t.Setenv(AllowCIDRsEnv, "10.0.0.0/8, 127.0.0.0/8")
	res, err := Client(nil).Get(srv.URL + "/redirect")
	if err != nil {
		t.Fatalf("allowed network: %v", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusFound {
		t.Fatalf("redirect must be returned, not followed: HTTP %d", res.StatusCode)
	}
}

func TestPublicAddressClassification(t *testing.T) {
	cases := map[string]bool{
		"140.82.112.3":    true,
		"2606:4700::1111": true,
		"127.0.0.1":       false,
		"10.1.2.3":        false,
		"172.16.0.1":      false,
		"192.168.1.1":     false,
		"169.254.169.254": false,
		"100.64.0.1":      false,
		"0.0.0.0":         false,
		"::1":             false,
		"fd00::1":         false,
		"fe80::1":         false,
		"224.0.0.1":       false,
		"198.18.0.1":      false,
	}
	for raw, want := range cases {
		if got := public(netip.MustParseAddr(raw)); got != want {
			t.Errorf("public(%s) = %v, want %v", raw, got, want)
		}
	}
	if err := checkAddress("[::ffff:127.0.0.1]:443", nil, nil); err == nil {
		t.Error("an IPv4-mapped loopback address must be refused")
	}
}

func TestHTTPSClientEnforcesCurrentHostAuthorizationBeforeTLS(t *testing.T) {
	t.Setenv(AllowCIDRsEnv, "")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	target := srv.Listener.Addr().String()
	var approved []netip.Addr
	lookup := func(_ context.Context, address string) ([]netip.Addr, error) {
		if address == target {
			return approved, nil
		}
		return nil, nil
	}
	client := Client(lookup)
	if _, err := client.Get(srv.URL); !errors.Is(err, ErrNonPublicAddress) {
		t.Fatalf("unregistered private host: %v", err)
	}

	t.Setenv(AllowCIDRsEnv, "127.0.0.1/32")
	approved = []netip.Addr{netip.MustParseAddr("10.1.2.3")}
	if _, err := client.Get(srv.URL); !errors.Is(err, ErrHTTPSAddressChanged) {
		t.Fatalf("registered host must use its approved addresses: %v", err)
	}
	t.Setenv(AllowCIDRsEnv, "")
	approved = []netip.Addr{netip.MustParseAddrPort(target).Addr()}
	var certificateError *tls.CertificateVerificationError
	if _, err := client.Get(srv.URL); !errors.As(err, &certificateError) {
		t.Fatalf("address authorization must still require TLS verification: %v", err)
	}

	client = Client(lookup)
	client.Transport.(*http.Transport).TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	res, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("approved host: HTTP %d", res.StatusCode)
	}

	approved = nil
	if _, err := client.Get(srv.URL); !errors.Is(err, ErrNonPublicAddress) {
		t.Fatalf("revoked host authorization: %v", err)
	}
}
