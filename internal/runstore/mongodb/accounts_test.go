// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoExecutionAccountsBootstrapAndProfileIsolation(t *testing.T) {
	ctx, fixture := testRepo(t, nil)
	accounts, err := OpenAccountsRepo(ctx, fixture.db)
	if err != nil {
		t.Fatal(err)
	}
	otherClient, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = otherClient.Disconnect(cleanup)
	})
	other, err := OpenAccountsRepo(ctx, otherClient.Database(fixture.db.Name()))
	if err != nil {
		t.Fatal(err)
	}
	const password = "fixture-local-password"
	const providerSecret = "fixture-provider-secret"
	external, err := accounts.RefreshIdentity(domain.User{LoginName: "GitHub-Foo", GitToken: providerSecret, PlatformRole: domain.PlatformRoleAdmin})
	if err != nil || external.ID <= 0 || domain.IsPlatformAdmin(external) || external.GitToken != "" {
		t.Fatalf("untrusted profile fields reached a new identity: id=%d err=%v", external.ID, err)
	}
	policy := accountstore.SignupPolicy{AllowSignup: true, AllowBootstrap: true}
	if _, _, err := other.RegisterLocalAccount(" github-foo ", password, policy); !errors.Is(err, accountstore.ErrLoginTaken) || accounts.CheckLocalPassword(external.ID, password) {
		t.Fatalf("case-variant signup took over an existing provider login: %v", err)
	}
	const contenders = 8
	var callers sync.WaitGroup
	type registration struct {
		user  domain.User
		first bool
		err   error
	}
	results := make(chan registration, contenders)
	start := make(chan struct{})
	for n := range contenders {
		callers.Go(func() {
			<-start
			store := accounts
			if n%2 == 1 {
				store = other
			}
			user, first, err := store.RegisterLocalAccount(fmt.Sprintf("fixture-owner-%d", n), password, policy)
			results <- registration{user, first, err}
		})
	}
	close(start)
	callers.Wait()
	close(results)
	seen := map[int64]bool{external.ID: true}
	var admin domain.User
	for result := range results {
		if result.err != nil || seen[result.user.ID] || result.user.ID <= 0 || domain.IsPlatformAdmin(result.user) != result.first {
			t.Fatalf("invalid registration or duplicate execution identity: id=%d first=%t error=%v", result.user.ID, result.first, result.err)
		}
		seen[result.user.ID] = true
		if result.first {
			if admin.ID != 0 {
				t.Fatal("independent Mongo clients bootstrapped two administrators")
			}
			admin = result.user
		}
	}
	if admin.ID == 0 {
		t.Fatal("no account obtained the initial administrator role")
	}
	if needed, err := accounts.NeedsLocalBootstrap(); err != nil || needed {
		t.Fatalf("bootstrap remained available after first accounts: %t %v", needed, err)
	}
	if _, _, err := other.RegisterLocalAccount("later-visitor", password, accountstore.SignupPolicy{AllowBootstrap: true}); !errors.Is(err, accountstore.ErrSignupClosed) {
		t.Fatalf("bootstrap-only policy admitted a later visitor: %v", err)
	}
	if _, refreshErr := other.RefreshIdentity(domain.User{ID: external.ID, LoginName: admin.LoginName}); !errors.Is(refreshErr, accountstore.ErrIdentityMismatch) {
		t.Fatalf("profile refresh accepted a foreign numeric ID: %v", refreshErr)
	}
	updated, err := other.RefreshIdentity(domain.User{ID: admin.ID, LoginName: admin.LoginName, ChineseName: "Updated fixture user", CodeBuddyAPIKey: providerSecret})
	if err != nil || !domain.IsPlatformAdmin(updated) || updated.ChineseName != "Updated fixture user" || !updated.CreatedAt.Equal(admin.CreatedAt) ||
		updated.CodeBuddyAPIKey != "" || !accounts.CheckLocalPassword(admin.ID, password) {
		t.Fatalf("profile refresh lost account role, creation time or password: id=%d err=%v", updated.ID, err)
	}
	var raw bson.Raw
	if err := fixture.db.Collection(accountEntries).FindOne(ctx, idFilter(admin.ID)).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(providerSecret)) || bytes.Contains(raw, []byte("password_hash")) {
		t.Fatal("public Mongo account contains credential data")
	}
	if err := fixture.db.Collection(localAccounts).FindOne(ctx, idFilter(admin.ID)).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if digest, ok := raw.Lookup("password_hash").StringValueOK(); !ok || len(digest) != 60 || bytes.Contains(raw, []byte(password)) {
		t.Fatal("local password was not stored in bcrypt-only form")
	}
}

func TestMongoExecutionAPITokenOwnerAndLifecycle(t *testing.T) {
	ctx, fixture := testRepo(t, nil)
	accounts, err := OpenAccountsRepo(ctx, fixture.db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := OpenTokensRepo(ctx, fixture.db)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "token-owner"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := accounts.RefreshIdentity(domain.User{LoginName: "token-peer"})
	if err != nil {
		t.Fatal(err)
	}
	const plain = "fixture-plain-api-token"
	digest := sha256.Sum256([]byte(plain))
	now := time.Now().UTC()
	expires := now.Add(15 * time.Minute)
	token := domain.APIToken{ID: "fixture-token", UserID: owner.ID, TokenHash: hex.EncodeToString(digest[:]), CreatedAt: now, ExpiresAt: &expires}
	if err := tokens.PutAPIToken(token); err != nil {
		t.Fatal(err)
	}
	duplicate := token
	duplicate.ID, duplicate.UserID = "duplicate", other.ID
	if err := tokens.PutAPIToken(duplicate); err == nil || len(tokens.APITokens(other.ID)) != 0 {
		t.Fatal("duplicate token hash persisted under a second owner")
	}
	if tokens.RevokeAPIToken(token.ID, other.ID, now) {
		t.Fatal("different account revoked an owned API token")
	}
	if rows := tokens.APITokens(owner.ID); len(rows) != 1 || rows[0].TokenHash != "" || rows[0].LastUsedAt != nil {
		t.Fatal("token listing returned authentication material or incorrect initial metadata")
	}
	for _, offset := range []time.Duration{0, 4 * time.Minute, 5 * time.Minute} {
		used, found := tokens.ActiveAPITokenByHash(token.TokenHash, now.Add(offset))
		want := now
		if offset >= apiTokenTouchDelay {
			want = now.Add(offset)
		}
		if !found || used.TokenHash != "" || used.UserID != owner.ID || used.LastUsedAt == nil || !used.LastUsedAt.Equal(want) {
			t.Fatalf("unexpected active token metadata at offset %s", offset)
		}
	}
	if _, found := tokens.ActiveAPITokenByHash(token.TokenHash, expires); found {
		t.Fatal("token was valid at its exact expiration")
	}
	if !tokens.RevokeAPIToken(token.ID, owner.ID, now.Add(time.Minute)) || tokens.RevokeAPIToken(token.ID, owner.ID, now.Add(time.Minute)) {
		t.Fatal("owner did not revoke the token once")
	}
	if _, found := tokens.ActiveAPITokenByHash(token.TokenHash, now); found {
		t.Fatal("revoked API token still authenticated")
	}
	if rows := tokens.APITokens(owner.ID); len(rows) != 1 || rows[0].RevokedAt == nil || rows[0].TokenHash != "" {
		t.Fatal("token listing did not preserve a safe revocation receipt")
	}
	var raw bson.Raw
	if err := fixture.db.Collection(apiTokenEntries).FindOne(ctx, idFilter(token.ID)).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if hash, ok := raw.Lookup("token_hash").StringValueOK(); !ok || hash != token.TokenHash || bytes.Contains(raw, []byte(plain)) {
		t.Fatal("Mongo API token was not stored as a SHA-256 digest only")
	}
}
