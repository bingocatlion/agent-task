// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestExecutionCredentialLookupContextAndLastUsed(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now().UTC().Truncate(time.Second)
	const hash = "fixture-hash"
	if err := s.PutAPIToken(domain.APIToken{ID: "lookup", UserID: 1, TokenHash: hash, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, ok, err := s.LookupActiveAPITokenByHash(ctx, hash, now); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled read: ok=%v err=%v", ok, err)
	}
	for _, test := range []struct{ at, want time.Duration }{{0, 0}, {4 * time.Minute, 0}, {6 * time.Minute, 6 * time.Minute}} {
		token, ok, err := s.LookupActiveAPITokenByHash(t.Context(), hash, now.Add(test.at))
		if err != nil || !ok || token.LastUsedAt == nil || !token.LastUsedAt.Equal(now.Add(test.want)) {
			t.Fatalf("at %v last used=%v ok=%v err=%v", test.at, token.LastUsedAt, ok, err)
		}
	}
	s.Close()
	if _, ok, err := s.LookupActiveAPITokenByHash(t.Context(), hash, now); ok || err == nil {
		t.Fatalf("failed read: ok=%v err=%v", ok, err)
	}
	if _, ok := s.ActiveAPITokenByHash(hash, now); ok {
		t.Fatal("legacy lookup authenticated after read failure")
	}
}
