// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func testAccountStores(t *testing.T) (context.Context, *AccountsRepo, *AccountsRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := OpenAccountsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("account store opened before its explicit migration")
	}
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	otherSession, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(otherSession.Close)
	other, err := OpenAccountsRepo(ctx, otherSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, accounts, other
}

func TestScyllaExecutionAccountIdentityCohortObservesRevokedRole(t *testing.T) {
	ctx, accounts, peer := testAccountStores(t)
	user, err := accounts.RefreshIdentity(domain.User{LoginName: "identity-cohort-fixture"})
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.SetUserPlatformRole(user.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	before, found, err := accounts.Identity(user.ID)
	if err != nil || !found || !domain.IsPlatformAdmin(before) {
		t.Fatalf("fixture identity did not have its original role: found=%t err=%v", found, err)
	}
	if err := peer.SetUserPlatformRole(user.ID, ""); err != nil {
		t.Fatal(err)
	}

	accounts.identityReads.window = 8 * time.Second
	const callers = 20
	type identityResult struct {
		user  domain.User
		found bool
		err   error
	}
	results := make(chan identityResult, callers)
	for range callers {
		go func() {
			current, found, err := accounts.Identity(user.ID)
			results <- identityResult{current, found, err}
		}()
	}
	batch := waitForFixedTargetCohort(t, ctx, &accounts.identityReads, user.ID, callers)
	batch.ready <- struct{}{}
	for range callers {
		result := waitForClosedReadSignal(t, results)
		if result.err != nil || !result.found || result.user.ID != user.ID || domain.IsPlatformAdmin(result.user) {
			t.Fatalf("fresh identity after revocation: found=%t err=%v", result.found, result.err)
		}
	}
}

func TestScyllaExecutionAccountsConcurrentBootstrapAndPrivacy(t *testing.T) {
	ctx, accounts, other := testAccountStores(t)
	const password = "test-scylla-local-password"
	const providerSecret = "test-provider-fixture-secret"
	if needed, err := accounts.NeedsLocalBootstrap(); err != nil || !needed {
		t.Fatalf("uninitialized bootstrap: %t %v", needed, err)
	}
	provider, err := accounts.RefreshIdentity(domain.User{LoginName: " Test-Provider ", GitToken: providerSecret, PlatformRole: domain.PlatformRoleAdmin})
	if err != nil || provider.ID <= 0 || provider.ID > maxAccountID || provider.LoginName != "Test-Provider" ||
		domain.IsPlatformAdmin(provider) || provider.GitToken != "" {
		t.Fatalf("untrusted provider profile fields reached account or invalid numeric ID: %v", err)
	}
	policy := accountstore.SignupPolicy{AllowSignup: true, AllowBootstrap: true}
	if _, _, err := other.RegisterLocalAccount(" test-PROVIDER ", password, policy); !errors.Is(err, accountstore.ErrLoginTaken) ||
		other.CheckLocalPassword(provider.ID, password) {
		t.Fatalf("local signup took over a provider login under another spelling: %v", err)
	}
	type enrollment struct {
		user  domain.User
		first bool
		err   error
	}
	const contenders = 6
	start, enrolled := make(chan struct{}), make(chan enrollment, contenders)
	var callers sync.WaitGroup
	for n := range contenders {
		callers.Go(func() {
			<-start
			store := accounts
			if n%2 != 0 {
				store = other
			}
			user, first, err := store.RegisterLocalAccount(fmt.Sprintf("Run-Local-%d", n), password, policy)
			enrolled <- enrollment{user, first, err}
		})
	}
	close(start)
	callers.Wait()
	close(enrolled)
	seen := map[int64]bool{provider.ID: true}
	var admin domain.User
	for result := range enrolled {
		if result.err != nil || result.user.ID <= 0 || result.user.ID > maxAccountID || seen[result.user.ID] || domain.IsPlatformAdmin(result.user) != result.first {
			t.Fatalf("invalid account enrollment or allocator collision: id=%d first=%t err=%v", result.user.ID, result.first, result.err)
		}
		seen[result.user.ID] = true
		byLogin, found, err := other.IdentityByLogin(" " + result.user.LoginName + " ")
		if err != nil || !found || byLogin.ID != result.user.ID {
			t.Fatalf("second session did not resolve original login and numeric address: %v", err)
		}
		if result.first {
			if admin.ID != 0 {
				t.Fatal("more than one account received automatic first admin")
			}
			admin = result.user
		}
	}
	if admin.ID == 0 || !accounts.CheckLocalPassword(admin.ID, password) || accounts.CheckLocalPassword(admin.ID, "incorrect-password") {
		t.Fatal("first admin not registered or local bcrypt authentication incorrect")
	}
	if needed, err := other.NeedsLocalBootstrap(); err != nil || needed {
		t.Fatalf("bootstrap remained open after the first account: %t %v", needed, err)
	}
	if _, _, err := accounts.RegisterLocalAccount("after-bootstrap", password, accountstore.SignupPolicy{AllowBootstrap: true}); !errors.Is(err, accountstore.ErrSignupClosed) {
		t.Fatalf("bootstrap-only signup accepted a later caller: %v", err)
	}
	if _, err := accounts.RefreshIdentity(domain.User{ID: provider.ID, LoginName: admin.LoginName}); !errors.Is(err, accountstore.ErrIdentityMismatch) {
		t.Fatalf("numeric account mismatch did not fail: %v", err)
	}
	remote, err := other.RefreshIdentity(domain.User{ID: admin.ID, LoginName: admin.LoginName, ChineseName: "Updated profile", ClaudeCodeAPIKey: providerSecret})
	if err != nil || !domain.IsPlatformAdmin(remote) || !remote.CreatedAt.Equal(admin.CreatedAt) || remote.ChineseName != "Updated profile" ||
		remote.ClaudeCodeAPIKey != "" || !accounts.CheckLocalPassword(admin.ID, password) {
		t.Fatalf("verified profile refresh did not preserve role, creation instant, and password: %v", err)
	}
	var profile, hash []byte
	if err := accounts.query(ctx, `SELECT profile, password_hash FROM `+accounts.table+` WHERE account_id = ?`, admin.ID).
		Consistency(gocql.LocalSerial).Scan(&profile, &hash); err != nil {
		t.Fatal(err)
	}
	public, err := json.Marshal(remote)
	if err != nil || len(hash) != 60 || !bytes.HasPrefix(hash, []byte("$2")) || bytes.Contains(hash, []byte(password)) ||
		bytes.Contains(profile, hash) || bytes.Contains(public, hash) || bytes.Contains(profile, []byte(providerSecret)) {
		t.Fatal("account profile or response leaked raw credentials or bcrypt was not stored separately")
	}
}

func stageScyllaAccount(t *testing.T, ctx context.Context, store *AccountsRepo, login, password string, signup bool) accountRow {
	t.Helper()
	canonical := accountstore.CanonicalLogin(login)
	address, err := store.findAccount(ctx, canonical, false)
	if err != nil || address.version != 0 {
		t.Fatalf("fixture account already occupied: %v", err)
	}
	stage, err := newAccount(address, canonical, accountLocal, accountStaged, login)
	if err != nil {
		t.Fatal(err)
	}
	stage.profile.SignupAllowed, stage.profile.BootstrapAllowed = signup, true
	stage.hash, err = accountstore.HashPassword(password)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := store.writeAccount(ctx, stage, true)
	clear(stage.hash)
	if err != nil || !stored {
		t.Fatalf("could not create real suspended account stage: %t %v", stored, err)
	}
	return stage
}

func TestScyllaExecutionAccountsRecoversReservedBootstrapAcrossSessions(t *testing.T) {
	ctx, first, replacement := testAccountStores(t)
	const password = "test-original-bootstrap-password"
	winner := stageScyllaAccount(t, ctx, first, "Interrupted-Admin", password, false)
	loser := stageScyllaAccount(t, ctx, first, "Abandoned-Candidate", password, false)
	if _, found, err := replacement.Identity(winner.id); err != nil || found || replacement.CheckLocalPassword(winner.id, password) {
		t.Fatalf("staging made login credentials visible: %v", err)
	}
	if _, _, err := replacement.RegisterLocalAccount(winner.canonical, "other-candidate-password", accountstore.SignupPolicy{AllowBootstrap: true}); !errors.Is(err, accountstore.ErrLoginTaken) {
		t.Fatalf("a different password opened an incomplete bootstrap: %v", err)
	}
	intent := accountBootstrap{id: winner.id, nonce: winner.nonce, mode: bootstrapLocalAdmin, state: bootstrapReserved, version: 1}
	if applied, err := first.writeBootstrap(ctx, intent, false); err != nil || !applied {
		t.Fatalf("publish durable bootstrap intent: %t %v", applied, err)
	}
	if _, found, err := replacement.IdentityByLogin(winner.canonical); err != nil || found || replacement.CheckLocalPassword(winner.id, password) {
		t.Fatalf("a durable reservation exposed provisional credentials: %v", err)
	}
	user, firstAdmin, err := replacement.RegisterLocalAccount(" interrupted-admin ", password, accountstore.SignupPolicy{AllowBootstrap: true})
	if err != nil || !firstAdmin || user.ID != winner.id || !domain.IsPlatformAdmin(user) || !replacement.CheckLocalPassword(winner.id, password) {
		t.Fatalf("replacement session did not recover exact first admin receipt: %v", err)
	}
	if err := first.SetUserPlatformRole(winner.id, ""); err != nil {
		t.Fatal(err)
	}
	if err := replacement.finishBootstrap(ctx, intent); err != nil {
		t.Fatal(err)
	}
	if current, found, err := first.Identity(winner.id); err != nil || !found || domain.IsPlatformAdmin(current) {
		t.Fatalf("old bootstrap recovery regranted a removed role: %v", err)
	}
	if needed, err := first.NeedsLocalBootstrap(); err != nil || needed {
		t.Fatalf("a closed bootstrap reopened after an operator role change: %v", err)
	}
	verified, err := first.RefreshIdentity(domain.User{LoginName: loser.canonical, DeptName: "Independent provider"})
	if err != nil || verified.ID != loser.id || verified.DeptName != "Independent provider" || replacement.CheckLocalPassword(loser.id, password) {
		t.Fatalf("an ineligible abandoned stage held a login or preserved its password: %v", err)
	}
}

func TestScyllaExecutionAccountsOperatorGrantClosesBootstrap(t *testing.T) {
	_, first, second := testAccountStores(t)
	profile, err := first.RefreshIdentity(domain.User{LoginName: "External-Setup-User"})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var ops sync.WaitGroup
	results := make(chan error, 2)
	ops.Go(func() {
		<-start
		results <- first.SetUserPlatformRole(profile.ID, " ADMIN ")
	})
	ops.Go(func() {
		<-start
		_, err := second.RefreshIdentity(domain.User{ID: profile.ID, LoginName: "EXTERNAL-SETUP-USER", StaffID: 73})
		results <- err
	})
	close(start)
	ops.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if user, ok, err := second.Identity(profile.ID); !ok || err != nil || user.StaffID != 73 || !domain.IsPlatformAdmin(user) {
		t.Fatalf("concurrent role grant and profile refresh lost a field: %v", err)
	}
	if needed, err := second.NeedsLocalBootstrap(); needed || err != nil {
		t.Fatalf("initial explicit administrator did not close bootstrap: %t %v", needed, err)
	}
	if _, _, err := second.RegisterLocalAccount("no-second-bootstrap", "test-other-local-password", accountstore.SignupPolicy{AllowBootstrap: true}); !errors.Is(err, accountstore.ErrSignupClosed) {
		t.Fatalf("bootstrap-only signup bypassed operator admin: %v", err)
	}
}

func TestScyllaExecutionAccountsSkipsReservedNumericCollision(t *testing.T) {
	ctx, first, second := testAccountStores(t)
	const login = "target-account"
	address := accountCandidateID(login, 0)
	// An occupied first candidate represents a numeric hash collision. It
	// must stay assigned even though the target login resolves past it.
	occupied, err := newAccount(accountRow{id: address}, "other-account", accountProvider, accountActive, "Other-Account")
	if err != nil {
		t.Fatal(err)
	}
	if saved, err := first.writeAccount(ctx, occupied, true); err != nil || !saved {
		t.Fatalf("reserve occupied numeric address: %t %v", saved, err)
	}
	account, err := second.RefreshIdentity(domain.User{LoginName: login})
	if err != nil || account.ID != accountCandidateID(login, 1) {
		t.Fatalf("target login overwrote a different account or skipped its next address: %v", err)
	}
	byLogin, found, err := first.IdentityByLogin(" TARGET-ACCOUNT ")
	if err != nil || !found || byLogin.ID != account.ID {
		t.Fatalf("canonical login did not resolve the prior collision: %v", err)
	}
	other, found, err := second.Identity(address)
	if err != nil || !found || other.LoginName != "Other-Account" {
		t.Fatalf("original numeric reservation was lost: %v", err)
	}
}
