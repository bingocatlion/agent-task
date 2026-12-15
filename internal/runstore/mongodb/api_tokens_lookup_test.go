// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func mongoAPITokenLookupFixture(t *testing.T, monitor *event.CommandMonitor) (context.Context, *TokensRepo, int64) {
	t.Helper()
	ctx, fixture := testRepo(t, monitor)
	accounts, err := OpenAccountsRepo(ctx, fixture.db)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "lookup-token-owner"})
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := OpenTokensRepo(ctx, fixture.db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, tokens, owner.ID
}

func mongoAPITokenLookupToken(t *testing.T, tokens *TokensRepo, owner int64, id string, now time.Time) domain.APIToken {
	t.Helper()
	hash := sha256.Sum256([]byte(id))
	expires := now.Add(time.Hour)
	token := domain.APIToken{ID: id, UserID: owner, TokenHash: hex.EncodeToString(hash[:]), CreatedAt: now, ExpiresAt: &expires}
	if err := tokens.PutAPIToken(token); err != nil {
		t.Fatal(err)
	}
	return token
}

func mongoAPITokenLookupPeer(t *testing.T, ctx context.Context, tokens *TokensRepo) *TokensRepo {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = client.Disconnect(cleanup)
	})
	peer, err := OpenTokensRepo(ctx, client.Database(tokens.db.Name()))
	if err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestMongoExecutionAPITokenLookupSeparatesInactiveFromFailures(t *testing.T) {
	ctx, tokens, owner := mongoAPITokenLookupFixture(t, nil)
	now := time.Now().UTC()
	token := mongoAPITokenLookupToken(t, tokens, owner, "lookup-token", now)
	if got, valid, err := tokens.LookupActiveAPITokenByHash(ctx, token.TokenHash, now); err != nil || !valid || got.ID != token.ID ||
		got.TokenHash != "" || got.LastUsedAt == nil || !got.LastUsedAt.Equal(now) {
		t.Fatalf("initial active token lookup did not produce safe, touched metadata: valid=%t err=%v", valid, err)
	}
	assertInactive := func(hash string, at time.Time) {
		t.Helper()
		if got, valid, err := tokens.LookupActiveAPITokenByHash(ctx, hash, at); err != nil || valid || got.ID != "" || got.TokenHash != "" {
			t.Fatalf("inactive token was misclassified: valid=%t err=%v", valid, err)
		}
	}
	assertInactive("invalid digest", now)
	absent := sha256.Sum256([]byte("missing lookup token"))
	assertInactive(hex.EncodeToString(absent[:]), now)
	assertInactive(token.TokenHash, *token.ExpiresAt)
	if !tokens.RevokeAPIToken(token.ID, owner, now) {
		t.Fatal("could not revoke fixture token")
	}
	assertInactive(token.TokenHash, now)

	active := mongoAPITokenLookupToken(t, tokens, owner, "lookup-live-token", now)
	failedCtx, cancel := context.WithCancel(ctx)
	cancel()
	if got, valid, err := tokens.LookupActiveAPITokenByHash(failedCtx, active.TokenHash, now); !errors.Is(err, context.Canceled) || valid || got.ID != "" {
		t.Fatalf("cancelled lookup was misclassified: valid=%t err=%v", valid, err)
	}
	peer := mongoAPITokenLookupPeer(t, ctx, tokens)
	if err := peer.db.Client().Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if got, valid, err := peer.LookupActiveAPITokenByHash(ctx, active.TokenHash, now); !errors.Is(err, errAPITokenAuthorityUnavailable) || valid || got.ID != "" {
		t.Fatalf("disconnected token store was misclassified: valid=%t err=%v", valid, err)
	}
	if got, valid := peer.ActiveAPITokenByHash(active.TokenHash, now); valid || got.ID != "" {
		t.Fatal("legacy two-result lookup no longer fails closed on outage")
	}

	// Reject writes of last-used metadata on this isolated fixture, while
	// the normal authority read still finds the active token.
	validator := bson.D{{Key: "last_used_at_ns", Value: bson.D{{Key: "$exists", Value: false}}}}
	if err := tokens.db.RunCommand(ctx, bson.D{{Key: "collMod", Value: apiTokenEntries}, {Key: "validator", Value: validator}}).Err(); err != nil {
		t.Fatal(err)
	}
	if got, valid, err := tokens.LookupActiveAPITokenByHash(ctx, active.TokenHash, now); !errors.Is(err, errAPITokenAuthorityUnavailable) || valid || got.ID != "" {
		t.Fatalf("guarded write failure was misclassified: valid=%t err=%v", valid, err)
	}
}

func TestMongoExecutionAPITokenLookupGuardUsesCurrentToken(t *testing.T) {
	var armed atomic.Bool
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName != "findAndModify" || cmd.Command.Lookup("findAndModify").StringValue() != apiTokenEntries || !armed.CompareAndSwap(true, false) {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	ctx, tokens, owner := mongoAPITokenLookupFixture(t, monitor)
	peer := mongoAPITokenLookupPeer(t, ctx, tokens)
	now := time.Now().UTC()
	token := mongoAPITokenLookupToken(t, tokens, owner, "guarded-lookup-token", now)
	type outcome struct {
		token  domain.APIToken
		active bool
		err    error
	}
	done := make(chan outcome, 1)
	armed.Store(true)
	go func() {
		got, active, err := tokens.LookupActiveAPITokenByHash(ctx, token.TokenHash, now)
		done <- outcome{got, active, err}
	}()
	select {
	case <-entered:
	case got := <-done:
		t.Fatalf("lookup returned before its guarded write: %v", got.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	advanced := now.Add(time.Minute)
	if got, active, err := peer.LookupActiveAPITokenByHash(ctx, token.TokenHash, advanced); err != nil || !active || got.LastUsedAt == nil || !got.LastUsedAt.Equal(advanced) {
		t.Fatalf("peer did not advance last use at the guard: active=%t err=%v", active, err)
	}
	release()
	select {
	case got := <-done:
		if got.err != nil || !got.active || got.token.LastUsedAt == nil || !got.token.LastUsedAt.Equal(advanced) || got.token.TokenHash != "" {
			t.Fatalf("guarded update did not reread the peer's metadata: active=%t err=%v", got.active, got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
