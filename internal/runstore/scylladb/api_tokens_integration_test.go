// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
)

func TestScyllaExecutionTokenCandidatesNeverOverrideHashAuthority(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	policy := accountstore.SignupPolicy{AllowBootstrap: true, AllowSignup: true}
	owner, _, err := accounts.RegisterLocalAccount("scylla-token-owner", "fixture-token-account-password", policy)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := accounts.RegisterLocalAccount("scylla-token-other", "fixture-token-account-password", policy)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := OpenTokensRepo(ctx, session, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	expires := now.Add(time.Hour)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("native-token-authority-fixture")))
	issued := domain.APIToken{ID: "fixture-token", UserID: owner.ID, Name: "CLI token", Prefix: "afp_fixture", TokenHash: digest, CreatedAt: now, ExpiresAt: &expires}
	if err := tokens.PutAPIToken(issued); err != nil {
		t.Fatal(err)
	}
	wrongID := issued
	wrongID.UserID = other.ID
	wrongID.TokenHash = fmt.Sprintf("%x", sha256.Sum256([]byte("conflicting-token-fixture")))
	if err := tokens.PutAPIToken(wrongID); !errors.Is(err, errAPITokenConflict) {
		t.Fatalf("a different owner replaced an existing token ID: %v", err)
	}
	shadow := issued
	shadow.UserID, shadow.ID = other.ID, "losing-hash-candidate"
	if err := tokens.PutAPIToken(shadow); !errors.Is(err, errAPITokenConflict) {
		t.Fatalf("a different token replaced an existing hash: %v", err)
	}
	if otherKey, err := tokens.tokenByID(ctx, shadow.ID); err != nil || otherKey.user != other.ID {
		t.Fatal("the test did not exercise a persisted losing candidate")
	}
	if listed := tokens.APITokens(other.ID); len(listed) != 0 || tokens.RevokeAPIToken(shadow.ID, other.ID, now) {
		t.Fatal("a losing candidate disclosed or revoked a different owner's token")
	}
	if current, ok := tokens.ActiveAPITokenByHash(strings.ToUpper(digest), now); !ok || current.ID != issued.ID || current.UserID != owner.ID ||
		current.TokenHash != "" || current.LastUsedAt == nil || !current.LastUsedAt.Equal(now) {
		t.Fatal("the live token did not resolve the exact authority or record last use")
	}
	if current, ok := tokens.ActiveAPITokenByHash(digest, now.Add(time.Minute)); !ok || current.LastUsedAt == nil || !current.LastUsedAt.Equal(now) {
		t.Fatal("a second authentication needlessly rewrote the token within the last-use interval")
	}
	if _, ok := tokens.ActiveAPITokenByHash(digest, expires); ok {
		t.Fatal("token expiry boundary authenticated a caller")
	}
	if tokens.RevokeAPIToken(issued.ID, other.ID, now) || !tokens.RevokeAPIToken(issued.ID, owner.ID, now) || tokens.RevokeAPIToken(issued.ID, owner.ID, now) {
		t.Fatal("revocation was not owner-scoped or applied more than once")
	}
	if _, ok := tokens.ActiveAPITokenByHash(digest, now); ok {
		t.Fatal("revoked token still authenticated")
	}
	if err := tokens.PutAPIToken(issued); !errors.Is(err, errAPITokenConflict) {
		t.Fatalf("a revoked token could be reissued through the original hash: %v", err)
	}
	if list := tokens.APITokens(owner.ID); len(list) != 1 || list[0].TokenHash != "" || list[0].RevokedAt == nil {
		t.Fatal("owner token metadata lost revocation or contained authentication material")
	}
}
