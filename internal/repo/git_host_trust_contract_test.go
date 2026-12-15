// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"golang.org/x/crypto/ssh"
)

func TestGitHostTrustStorageContract(t *testing.T) {
	for _, engine := range []struct {
		name string
		open func(*testing.T) func() (*Store, error)
	}{
		{"sqlite", openSQLiteContractFixture},
		{"mysql", func(t *testing.T) func() (*Store, error) {
			return openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_GIT_HOST_TRUST_DSN")
		}},
		{"postgres", func(t *testing.T) func() (*Store, error) {
			return openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_GIT_HOST_TRUST_DSN")
		}},
	} {
		t.Run(engine.name, func(t *testing.T) {
			open := engine.open(t)
			first, err := open()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(first.Close)
			second, err := open()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(second.Close)
			t.Run("ssh", func(t *testing.T) { testGitSSHHostTrustContract(t, first, second) })
			t.Run("http", func(t *testing.T) { testGitHTTPHostTrustContract(t, first, second) })
			t.Run("https", func(t *testing.T) { testGitHTTPSHostRevisionContract(t, first) })
		})
	}
}

func testGitSSHHostTrustContract(t *testing.T, first, second *Store) {
	t.Helper()
	ctx := t.Context()
	admin, peer := first.SSHHostStorage(), second.SSHHostStorage()
	const endpoint = "ssh-contract.invalid:2222"
	const malformed = "Legacy/SSH-contract\r"
	const noncanonical = "UPPER-SSH-contract.invalid:22"
	const legacyRevision = "Legacy-修订"
	originalKey := fixtureSSHHostPublicKey(t, 1)
	if err := first.DB.WithContext(ctx).Create(&[]PlatformGitSSHHost{
		{Host: endpoint, PublicKeys: originalKey, Revision: ""},
		{Host: malformed, PublicKeys: "invalid key", Revision: legacyRevision},
		{Host: noncanonical, PublicKeys: originalKey, Revision: legacyRevision},
	}).Error; err != nil {
		t.Fatal(err)
	}
	entries, err := peer.ListPlatformGitSSHHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byHost := make(map[string]gitcredentialstore.SSHHost)
	for _, entry := range entries {
		byHost[entry.Host] = entry
	}
	if byHost[endpoint] != (gitcredentialstore.SSHHost{Host: endpoint, PublicKeys: originalKey}) ||
		byHost[malformed] != (gitcredentialstore.SSHHost{Host: malformed, PublicKeys: "invalid key", Revision: legacyRevision}) {
		t.Fatal("legacy SQL host records did not retain exact contents through the adapter")
	}
	pins, err := admin.PlatformSSHKnownHosts(ctx, []string{endpoint, malformed, strings.ToLower(noncanonical)})
	if err != nil || string(pins) != "[ssh-contract.invalid]:2222 "+originalKey+"\n" {
		t.Fatalf("known_hosts must include exactly the valid scoped key: %q, %v", pins, err)
	}
	if err := peer.DeletePlatformGitSSHHost(ctx, malformed, strings.ToLower(legacyRevision)); !errors.Is(err, gitcredentialstore.ErrSSHHostChanged) {
		t.Fatalf("alternate revision removed an old record: %v", err)
	}
	if err := peer.DeletePlatformGitSSHHost(ctx, strings.ToLower(noncanonical), legacyRevision); !errors.Is(err, gitcredentialstore.ErrSSHHostChanged) {
		t.Fatalf("alternate authority removed an old record: %v", err)
	}
	if err := peer.DeletePlatformGitSSHHost(ctx, malformed, legacyRevision); err != nil {
		t.Fatalf("exact legacy authority and revision did not remove the row: %v", err)
	}

	a := gitcredentialstore.SSHHost{Host: endpoint, PublicKeys: fixtureSSHHostPublicKey(t, 2)}
	b := gitcredentialstore.SSHHost{Host: endpoint, PublicKeys: fixtureSSHHostPublicKey(t, 3)}
	if err := admin.CreatePlatformGitSSHHost(ctx, &a); !errors.Is(err, gitcredentialstore.ErrSSHHostExists) {
		t.Fatalf("duplicate SQL host did not return the shared conflict: %v", err)
	}
	requireOneGitHostCASWinner(t, gitcredentialstore.ErrSSHHostChanged,
		func() error { return admin.UpdatePlatformGitSSHHost(ctx, &a, "") },
		func() error { return peer.UpdatePlatformGitSSHHost(ctx, &b, "") },
	)
	winner := a
	if winner.Revision == "" {
		winner = b
	}
	if winner.Revision == "" || a.Revision != "" && b.Revision != "" {
		t.Fatal("only the successful blank-revision repair should publish a fresh revision")
	}
	if err := peer.DeletePlatformGitSSHHost(ctx, endpoint, ""); !errors.Is(err, gitcredentialstore.ErrSSHHostChanged) {
		t.Fatalf("legacy blank revision removed a repaired row: %v", err)
	}
	pins, err = peer.PlatformSSHKnownHosts(ctx, []string{endpoint})
	if err != nil || string(pins) != "[ssh-contract.invalid]:2222 "+winner.PublicKeys+"\n" {
		t.Fatalf("scoped known_hosts diverged from the successful CAS: %q, %v", pins, err)
	}
	if err := admin.DeletePlatformGitSSHHost(ctx, endpoint, winner.Revision); err != nil {
		t.Fatal(err)
	}
	if pins, err := peer.PlatformSSHKnownHosts(ctx, []string{endpoint}); err != nil || len(pins) != 0 {
		t.Fatalf("deleted host still supplied trust: %q, %v", pins, err)
	}
}

func fixtureSSHHostPublicKey(t *testing.T, seed byte) string {
	t.Helper()
	raw := ed25519.PublicKey(bytes.Repeat([]byte{seed}, ed25519.PublicKeySize))
	key, err := ssh.NewPublicKey(raw)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key)))
}

func testGitHTTPHostTrustContract(t *testing.T, first, second *Store) {
	t.Helper()
	ctx := t.Context()
	admin, peer := first.HTTPHostStorage(), second.HTTPHostStorage()
	const endpoint = "git-contract.invalid:8080"
	const legacyRevision = "Legacy-REV"
	legacy := PlatformGitHTTPHost{Host: endpoint, Revision: legacyRevision}
	if err := first.DB.WithContext(ctx).Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	rows, err := admin.ListPlatformGitHTTPHosts(ctx)
	if err != nil || len(rows) != 1 || rows[0] != (gitcredentialstore.HTTPHost(legacy)) {
		t.Fatalf("HTTP host listing changed the legacy identity or revision: %+v, %v", rows, err)
	}
	if err := admin.CreatePlatformGitHTTPHost(ctx, &gitcredentialstore.HTTPHost{Host: endpoint}); !errors.Is(err, gitcredentialstore.ErrHTTPHostExists) {
		t.Fatalf("duplicate HTTP host did not return the shared conflict: %v", err)
	}
	if err := admin.DeletePlatformGitHTTPHost(ctx, endpoint, strings.ToLower(legacyRevision)); !errors.Is(err, gitcredentialstore.ErrHTTPHostChanged) {
		t.Fatalf("alternate revision removed plaintext authorization: %v", err)
	}
	if err := peer.DeletePlatformGitHTTPHost(ctx, strings.ToUpper(endpoint), legacyRevision); !errors.Is(err, gitcredentialstore.ErrHTTPHostChanged) {
		t.Fatalf("alternate authority removed plaintext authorization: %v", err)
	}
	for authority, want := range map[string]bool{
		endpoint: true, strings.ToUpper(endpoint): false, "git-contract.invalid": false,
	} {
		if allowed, err := peer.PlatformGitHTTPHostAuthorized(ctx, authority); err != nil || allowed != want {
			t.Fatalf("plaintext trust for %s = %v, %v; want %v", authority, allowed, err, want)
		}
	}
	requireOneGitHostCASWinner(t, gitcredentialstore.ErrHTTPHostChanged,
		func() error { return admin.DeletePlatformGitHTTPHost(ctx, endpoint, legacyRevision) },
		func() error { return peer.DeletePlatformGitHTTPHost(ctx, endpoint, legacyRevision) },
	)
	if allowed, err := admin.PlatformGitHTTPHostAuthorized(ctx, endpoint); err != nil || allowed {
		t.Fatalf("deleted plaintext authorization remains effective: %v, %v", allowed, err)
	}
	created := gitcredentialstore.HTTPHost{Host: endpoint}
	if err := peer.CreatePlatformGitHTTPHost(ctx, &created); err != nil || created.Revision == "" || created.Revision == legacyRevision {
		t.Fatalf("re-created plaintext host did not receive a fresh revision: %+v, %v", created, err)
	}
	if err := admin.DeletePlatformGitHTTPHost(ctx, endpoint, legacyRevision); !errors.Is(err, gitcredentialstore.ErrHTTPHostChanged) {
		t.Fatalf("old revision removed the re-created authority: %v", err)
	}
	if err := peer.DeletePlatformGitHTTPHost(ctx, endpoint, created.Revision); err != nil {
		t.Fatal(err)
	}
}

func testGitHTTPSHostRevisionContract(t *testing.T, storage *Store) {
	t.Helper()
	ctx := t.Context()
	entry := PlatformGitHTTPSHost{Host: "secure-git-contract.invalid", Platform: domain.GitPlatformOther,
		Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.1")}, Revision: "旧-AbC"}
	if err := storage.DB.WithContext(ctx).Create(&entry).Error; err != nil {
		t.Fatal(err)
	}
	expected := entry.Revision
	entry.Addresses = []netip.Addr{netip.MustParseAddr("192.0.2.2")}
	if err := storage.UpdatePlatformGitHTTPSHost(ctx, &entry, "旧-abc"); !errors.Is(err, ErrGitHTTPSHostChanged) {
		t.Fatalf("HTTPS compare-and-swap accepted a byte-different revision: %v", err)
	}
	if err := storage.UpdatePlatformGitHTTPSHost(ctx, &entry, expected); err != nil || entry.Revision == "" || entry.Revision == expected {
		t.Fatalf("exact HTTPS update did not rotate its revision: %+v, %v", entry, err)
	}
	if err := storage.DeletePlatformGitHTTPSHost(ctx, strings.ToUpper(entry.Host), entry.Revision); !errors.Is(err, ErrGitHTTPSHostChanged) {
		t.Fatalf("HTTPS delete accepted a byte-different authority: %v", err)
	}
	if err := storage.DeletePlatformGitHTTPSHost(ctx, entry.Host, expected); !errors.Is(err, ErrGitHTTPSHostChanged) {
		t.Fatalf("HTTPS delete accepted the pre-update revision: %v", err)
	}
	if err := storage.DeletePlatformGitHTTPSHost(ctx, entry.Host, entry.Revision); err != nil {
		t.Fatal(err)
	}
}

func requireOneGitHostCASWinner(t *testing.T, stale error, first, second func() error) {
	t.Helper()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, operation := range []func() error{first, second} {
		go func() {
			<-start
			results <- operation()
		}()
	}
	close(start)
	one, two := <-results, <-results
	if !(one == nil && errors.Is(two, stale) || two == nil && errors.Is(one, stale)) {
		t.Fatalf("expected one successful compare-and-swap and one stale revision, got %v and %v", one, two)
	}
}
