// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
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

func TestScyllaExecutionTokenInitialReadCohortKeepsExpiryAndRevocationFresh(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	policy := accountstore.SignupPolicy{AllowBootstrap: true, AllowSignup: true}
	owner, _, err := accounts.RegisterLocalAccount("scylla-token-cohort-owner", "fixture-token-account-password", policy)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := OpenTokensRepo(ctx, session, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	peerSession, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peerSession.Close)
	peer, err := OpenTokensRepo(ctx, peerSession, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	// The test releases the reads in order. Keep the collection window
	// below LookupActiveAPITokenByHash's normal command deadline.
	tokens.initialReads.window = 5 * time.Second
	requests, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	now := time.Now().UTC()
	expires := now.Add(time.Minute)
	put := func(t *testing.T, name string, used *time.Time) domain.APIToken {
		t.Helper()
		issued := domain.APIToken{ID: name, UserID: owner.ID, TokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte(name))),
			CreatedAt: now, ExpiresAt: &expires, LastUsedAt: used}
		if err := tokens.PutAPIToken(issued); err != nil {
			t.Fatal(err)
		}
		return issued
	}
	type lookupResult struct {
		token  domain.APIToken
		active bool
		err    error
	}
	lookup := func(ctx context.Context, hash string, at time.Time) <-chan lookupResult {
		result := make(chan lookupResult, 1)
		go func() {
			token, active, err := tokens.LookupActiveAPITokenByHash(ctx, hash, at)
			result <- lookupResult{token, active, err}
		}()
		return result
	}
	// Keep the actual LOCAL_QUORUM SELECT in flight from the waiters'
	// perspective after it reads the row, without changing production I/O.
	pause := func(hash string) (<-chan error, chan<- struct{}) {
		read := make(chan error, 1)
		release := make(chan struct{})
		go func() {
			_, _ = tokens.initialReads.Do(requests, hash, func(ctx context.Context, hash string) (tokenRecord, error) {
				record, err := tokens.tokenByHash(ctx, hash, gocql.LocalQuorum)
				read <- err
				select {
				case <-release:
				case <-ctx.Done():
					return tokenRecord{}, ctx.Err()
				}
				return record, err
			})
		}()
		return read, release
	}
	t.Run("same-row-own-expiry-and-cancellation", func(t *testing.T) {
		issued := put(t, "token-cohort-expiry", &now)
		read, release := pause(issued.TokenHash)
		first := waitForFixedTargetCohort(t, ctx, &tokens.initialReads, issued.TokenHash, 1)
		live := lookup(requests, strings.ToUpper(issued.TokenHash), expires.Add(-time.Nanosecond))
		expired := lookup(requests, issued.TokenHash, expires)
		caller, cancel := context.WithCancel(requests)
		defer cancel()
		cancelled := lookup(caller, issued.TokenHash, now)
		if got := waitForFixedTargetCohort(t, ctx, &tokens.initialReads, issued.TokenHash, 4); got != first {
			t.Fatal("the same canonical hash did not join one unopened read")
		}
		first.ready <- struct{}{}
		if err := waitForClosedReadSignal(t, read); err != nil {
			t.Fatal(err)
		}
		cancel()
		if got := waitForClosedReadSignal(t, cancelled); !errors.Is(got.err, context.Canceled) || got.active {
			t.Fatalf("cancelled lookup used a shared result: active=%t err=%v", got.active, got.err)
		}
		close(release)
		if got := waitForClosedReadSignal(t, live); got.err != nil || !got.active || got.token.ID != issued.ID ||
			got.token.LastUsedAt == nil || !got.token.LastUsedAt.Equal(now) || got.token.TokenHash != "" {
			t.Fatalf("live caller did not retain its own expiry and touch decision: active=%t err=%v", got.active, got.err)
		}
		if got := waitForClosedReadSignal(t, expired); got.err != nil || got.active {
			t.Fatalf("expiry boundary inherited an active caller's decision: active=%t err=%v", got.active, got.err)
		}
	})
	t.Run("later-revocation-and-touch-race", func(t *testing.T) {
		issued := put(t, "token-cohort-revoke", nil)
		read, release := pause(issued.TokenHash)
		first := waitForFixedTargetCohort(t, ctx, &tokens.initialReads, issued.TokenHash, 1)
		before := lookup(requests, issued.TokenHash, now)
		waitForFixedTargetCohort(t, ctx, &tokens.initialReads, issued.TokenHash, 2)
		first.ready <- struct{}{}
		if err := waitForClosedReadSignal(t, read); err != nil {
			t.Fatal(err)
		}
		if !peer.RevokeAPIToken(issued.ID, owner.ID, now) {
			t.Fatal("peer did not publish the revocation")
		}
		after := lookup(requests, issued.TokenHash, now)
		later := waitForFixedTargetCohort(t, ctx, &tokens.initialReads, issued.TokenHash, 1)
		if later == first {
			t.Fatal("post-revocation caller joined an already-started read")
		}
		later.ready <- struct{}{}
		if got := waitForClosedReadSignal(t, after); got.err != nil || got.active {
			t.Fatalf("fresh read missed committed revocation: active=%t err=%v", got.active, got.err)
		}
		close(release)
		if got := waitForClosedReadSignal(t, before); got.err != nil || got.active {
			t.Fatalf("a rejected touch did not reconcile revocation: active=%t err=%v", got.active, got.err)
		}
		stored, err := peer.tokenByHash(ctx, issued.TokenHash, gocql.LocalSerial)
		if err != nil || stored.revoked != now.UnixNano() || stored.used != 0 {
			t.Fatalf("late touch changed revoked authority: err=%v", err)
		}
	})
}
