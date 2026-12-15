// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func mongoGitHTTPSFixture(t *testing.T) (context.Context, *mongo.Database, *GitHTTPSRepo, int64, int64) {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	keyring, err := credcrypt.Parse("git-fixture:" + base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))))
	if err != nil {
		t.Fatal(err)
	}
	repos, _, err := OpenExecutionStores(ctx, db, keyring)
	if err != nil {
		t.Fatal(err)
	}
	alice, err := repos.Accounts.RefreshIdentity(domain.User{LoginName: "mongo-git-fixture-alice"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := repos.Accounts.RefreshIdentity(domain.User{LoginName: "mongo-git-fixture-bob"})
	if err != nil {
		t.Fatal(err)
	}
	return ctx, db, repos.GitHTTPS, alice.ID, bob.ID
}

func TestMongoGitHTTPSCredentialOwnersEncryptionAndCheckoutScope(t *testing.T) {
	ctx, db, store, alice, bob := mongoGitHTTPSFixture(t)
	const (
		host       = "git.example.invalid"
		customPort = host + ":8443"
		otherHost  = "unrequested.example.invalid"
		aliceToken = "fixture-alice-opaque-token"
		bobToken   = "fixture-bob-opaque-token"
		portToken  = "fixture-port-opaque-token"
		rotated    = "fixture-alice-rotated-token"
	)
	input := func(authority, token string) domain.GitHTTPCredentialSecret {
		return domain.GitHTTPCredentialSecret{
			GitHTTPCredential: domain.GitHTTPCredential{Host: authority, Name: "Fixture credential", Platform: domain.GitPlatformOther, Username: "git"},
			Token:             token,
		}
	}
	for _, entry := range []struct {
		id int64
		v  domain.GitHTTPCredentialSecret
	}{
		{alice, input("HTTPS://Git.Example.Invalid:443/", aliceToken)},
		{alice, input(customPort, portToken)},
		{alice, input(otherHost, "fixture-unrequested-token")},
		{bob, input(host, bobToken)},
	} {
		if err := store.SaveGitHTTPCredential(ctx, entry.id, "", entry.v); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SaveGitHTTPCredential(ctx, alice, "", input(host, aliceToken)); !errors.Is(err, gitcredentialstore.ErrCredentialExists) {
		t.Fatalf("same authority alias allowed duplicates: %v", err)
	}
	if err := store.SaveGitHTTPCredential(ctx, alice, "", input("http://"+host, aliceToken)); err == nil {
		t.Fatal("plain HTTP credential was accepted")
	}
	if err := store.SaveGitHTTPCredential(ctx, alice, "", input("missing-token.example.invalid", "")); !errors.Is(err, gitcredentialstore.ErrTokenRequired) {
		t.Fatalf("new credential without token: %v", err)
	}
	id := gitHTTPSCredentialID(host)
	if err := store.SaveGitHTTPCredential(ctx, alice, id, input(customPort, rotated)); !errors.Is(err, gitcredentialstore.ErrCredentialMissing) {
		t.Fatalf("an update changed the authority of a credential: %v", err)
	}
	if err := store.SaveGitHTTPCredential(ctx, bob, gitHTTPSCredentialID(otherHost), input(otherHost, bobToken)); !errors.Is(err, gitcredentialstore.ErrCredentialMissing) {
		t.Fatalf("an update reached another user's row: %v", err)
	}
	kept := input(host, "")
	kept.Name = "Renamed"
	if err := store.SaveGitHTTPCredential(ctx, alice, id, kept); err != nil {
		t.Fatal(err)
	}
	entry, found, err := store.GitHTTPCredentialByID(ctx, alice, id)
	if err != nil || !found || entry.Token != aliceToken || entry.Name != "Renamed" {
		t.Fatalf("metadata-only update lost the existing token or name: found=%t error=%v", found, err)
	}
	if err := store.SaveGitHTTPCredential(ctx, alice, id, input(host, rotated)); err != nil {
		t.Fatal(err)
	}
	public, err := store.GitHTTPCredentials(ctx, alice)
	if err != nil || len(public) != 3 {
		t.Fatalf("metadata list size=%d: %v", len(public), err)
	}
	if raw, err := json.Marshal(public); err != nil || strings.Contains(string(raw), "token") {
		t.Fatalf("metadata JSON included token data: %v", err)
	}
	var physical gitHTTPSCredentialDoc
	if err := db.Collection(gitHTTPSCredentialEntries).FindOne(ctx, gitHTTPSCredentialFilter(alice, id)).Decode(&physical); err != nil {
		t.Fatal(err)
	}
	if !credcrypt.IsSealed(physical.TokenBox) || strings.Contains(physical.TokenBox, rotated) {
		t.Fatal("credential was not encrypted in MongoDB")
	}

	pin := gitcredentialstore.HTTPSHost{Host: customPort, Platform: domain.GitPlatformOther,
		Addresses: []netip.Addr{netip.MustParseAddr("10.12.34.9")}}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &pin); err != nil {
		t.Fatal(err)
	}
	checkout, err := store.ResolveGitHTTPSCheckout(ctx, alice, []string{"https://" + host + ":443", customPort, host})
	if err != nil || len(checkout.Credentials) != 2 || len(checkout.Origins) != 2 ||
		checkout.Credentials[host].Token != rotated || checkout.Credentials[customPort].Token != portToken ||
		!reflect.DeepEqual(checkout.Origins[customPort], []string{"10.12.34.9"}) {
		t.Fatalf("checkout did not isolate credentials and origins by user, scheme and port: %v", err)
	}
	if addrs, exists := checkout.Origins[host]; !exists || addrs != nil {
		t.Fatal("the default egress decision was not explicit for the requested authority")
	}
	bobCheckout, err := store.ResolveGitHTTPSCheckout(ctx, bob, []string{host, customPort})
	if err != nil || len(bobCheckout.Credentials) != 1 || bobCheckout.Credentials[host].Token != bobToken {
		t.Fatalf("a Runner could read another account's Git credential: %v", err)
	}
	keyless, err := OpenGitHTTPSRepo(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyless.SaveGitHTTPCredential(ctx, alice, "", input("no-key.example.invalid", rotated)); !errors.Is(err, credcrypt.ErrKeyMissing) {
		t.Fatalf("write without encryption key: %v", err)
	}
	if output, err := keyless.ResolveGitHTTPSCheckout(ctx, alice, []string{host}); !errors.Is(err, gitcredentialstore.ErrStoreUnavailable) || output.Credentials != nil {
		t.Fatal("unknown encryption key did not fail closed")
	}
	// Copying a valid ciphertext onto a different user/host must not decrypt.
	if _, err := db.Collection(gitHTTPSCredentialEntries).UpdateOne(ctx,
		gitHTTPSCredentialFilter(bob, id), bson.D{{Key: "$set", Value: bson.D{{Key: "token_box", Value: physical.TokenBox}}}}); err != nil {
		t.Fatal(err)
	}
	if output, err := store.ResolveGitHTTPSCheckout(ctx, bob, []string{host, customPort}); !errors.Is(err, gitcredentialstore.ErrStoreUnavailable) ||
		output.Credentials != nil || output.Origins != nil {
		t.Fatal("ciphertext bound to a different account was accepted or resulted in partial disclosure")
	}
	if err := store.DeleteGitHTTPCredential(ctx, alice, id); err != nil {
		t.Fatal(err)
	}
	if output, err := store.ResolveGitHTTPSCheckout(ctx, alice, []string{host}); err != nil || len(output.Credentials) != 0 {
		t.Fatalf("removed user credential remained available to newly claimed work: %v", err)
	}
}

func TestMongoGitHTTPSHostCASAndMalformedPolicy(t *testing.T) {
	ctx, db, store, alice, _ := mongoGitHTTPSFixture(t)
	const host = "git.internal.example.invalid:444"
	invalid := gitcredentialstore.HTTPSHost{Host: host, Platform: domain.GitPlatformGitLab,
		Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &invalid); err == nil {
		t.Fatal("local-only address was accepted as persisted Git HTTPS policy")
	}
	entry := gitcredentialstore.HTTPSHost{Host: "https://" + host + "/", Platform: domain.GitPlatformGitLab,
		Addresses: []netip.Addr{netip.MustParseAddr("10.2.3.10"), netip.MustParseAddr("10.2.3.2"), netip.MustParseAddr("::ffff:10.2.3.10")}}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &entry); err != nil || entry.Host != host || len(entry.Addresses) != 2 || entry.Revision == "" {
		t.Fatalf("current Git HTTPS policy was not canonicalized: %v", err)
	}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &entry); !errors.Is(err, gitcredentialstore.ErrHostExists) {
		t.Fatalf("duplicate host did not report an existing policy: %v", err)
	}
	var group sync.WaitGroup
	start := make(chan struct{})
	outcomes := make(chan error, 2)
	for _, address := range []string{"10.9.4.11", "10.9.4.12"} {
		group.Go(func() {
			<-start
			next := entry
			next.Addresses = []netip.Addr{netip.MustParseAddr(address)}
			outcomes <- store.UpdatePlatformGitHTTPSHost(ctx, &next, entry.Revision)
		})
	}
	close(start)
	group.Wait()
	close(outcomes)
	var committed, stale int
	for err := range outcomes {
		switch {
		case err == nil:
			committed++
		case errors.Is(err, gitcredentialstore.ErrHostChanged):
			stale++
		default:
			t.Fatal(err)
		}
	}
	if committed != 1 || stale != 1 {
		t.Fatalf("same-revision writes had committed=%d, stale=%d", committed, stale)
	}
	if err := store.DeletePlatformGitHTTPSHost(ctx, host, entry.Revision); !errors.Is(err, gitcredentialstore.ErrHostChanged) {
		t.Fatalf("a stale delete removed the newer host policy: %v", err)
	}
	current, err := store.ListPlatformGitHTTPSHosts(ctx)
	if err != nil || len(current) != 1 || current[0].Host != host || current[0].Revision == entry.Revision {
		t.Fatalf("updated policy receipt differs: %v", err)
	}
	if _, err := db.Collection(gitHTTPSHostEntries).UpdateOne(ctx, idFilter(host),
		bson.D{{Key: "$set", Value: bson.D{{Key: "addresses", Value: bson.A{}}}}}); err != nil {
		t.Fatal(err)
	}
	if addresses, err := store.PlatformGitHTTPSAddresses(ctx, host); err == nil || addresses != nil {
		t.Fatal("malformed stored allowlist yielded a permissive fallback")
	}
	if output, err := store.ResolveGitHTTPSCheckout(ctx, alice, []string{host}); err == nil || output.Origins != nil {
		t.Fatal("Runner received an egress policy from corrupt storage")
	}
	if err := store.DeletePlatformGitHTTPSHost(ctx, host, current[0].Revision); err != nil {
		t.Fatal(err)
	}
	if addresses, err := store.PlatformGitHTTPSAddresses(ctx, host); err != nil || addresses != nil {
		t.Fatalf("deleted policy did not restore default egress rules: %v", err)
	}
}

func TestMongoGitHTTPSCatalogRequiresExplicitV13Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 12
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("read v12 audit history: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || audit.TargetVersion != len(plans) ||
		len(audit.Pending) != len(plans)-prior || len(audit.Pending) < 2 || audit.Pending[0].Version != 13 ||
		audit.Pending[0].Filename != plans[prior].record.Filename || audit.Pending[0].SHA256 != plans[prior].record.SHA256 || audit.Pending[1].Version != 14 {
		t.Fatalf("runtime open did not require the explicit Git HTTPS migration: %v", err)
	}
	names, err := db.ListCollectionNames(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: bson.A{gitHTTPSHostEntries, gitHTTPSCredentialEntries}}}}})
	if err != nil || len(names) != 0 {
		t.Fatalf("runtime open created Git HTTPS collections: %v", err)
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != len(plans) || !slices.Equal(before, after[:prior]) || after[prior].Version != 13 ||
		after[prior].Filename != plans[prior].record.Filename || after[prior].SHA256 != plans[prior].record.SHA256 || after[prior].AppliedAt.IsZero() || after[prior+1].Version != 14 {
		t.Fatalf("upgrade changed prior audit records or did not install v13: %v", err)
	}
	if repo, _, err := OpenExecutionStores(ctx, db, nil); err != nil || repo.GitHTTPS == nil {
		t.Fatalf("runtime could not open the explicitly migrated Git HTTPS store: %v", err)
	}
}
