// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionGitHTTPSAuthorityAndEncryptedOwnerScope(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "git-https-owner"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := accounts.RefreshIdentity(domain.User{LoginName: "git-https-other"})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := credcrypt.Parse("fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenGitHTTPSRepo(ctx, session, keyspace, accounts, keys)
	if err != nil {
		t.Fatal(err)
	}
	const host = "git.example.invalid:9443"
	const token = "original-owner-fixture-git-token"
	input := domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Host: host,
		Name: "Owner Git token", Platform: domain.GitPlatformOther, Username: "fixture-user"}, Token: token}
	if err := store.SaveGitHTTPCredential(ctx, owner.ID, "", input); err != nil {
		t.Fatal(err)
	}
	id := artifactDigest([]byte(host))
	row, found, err := store.readGitCredential(ctx, owner.ID, id)
	if err != nil || !found || !credcrypt.IsSealed(row.box) || strings.Contains(row.box, token) {
		t.Fatalf("stored owner credential is not scoped ciphertext: %t %v", found, err)
	}
	if _, err := store.ResolveGitHTTPSCheckout(ctx, owner.ID, []string{host}); !errors.Is(err, ErrGitHTTPSOriginNotAuthorized) {
		t.Fatalf("personal token implicitly entitled an unapproved origin: %v", err)
	}
	policy := gitcredentialstore.HTTPSHost{Host: host, Platform: domain.GitPlatformOther, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")}}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &policy); err != nil {
		t.Fatal(err)
	}
	choices, err := store.GitHTTPSHostChoices(ctx)
	if err != nil || len(choices) != 1 || choices[0].Host != host {
		t.Fatalf("bounded host directory lost its exact endpoint: %+v %v", choices, err)
	}
	got, err := store.ResolveGitHTTPSCheckout(ctx, owner.ID, []string{"https://" + host})
	if err != nil || got.Credentials[host].Token != token || len(got.Origins[host]) != 1 || got.Origins[host][0] != "192.0.2.10" {
		t.Fatalf("checkout did not resolve its owner/exact pinned origin: %v", err)
	}
	result, err := store.ResolveGitHTTPSCheckout(ctx, other.ID, []string{host})
	if err != nil || len(result.Credentials) != 0 {
		t.Fatalf("another owner received the original token: %v", err)
	}
	if err := store.SaveGitHTTPCredential(ctx, other.ID, id, input); !errors.Is(err, gitcredentialstore.ErrCredentialMissing) {
		t.Fatalf("foreign owner created a credential through edits: %v", err)
	}
	metadataChange := input
	metadataChange.Token, metadataChange.Name = "", "Renamed token"
	if err := store.SaveGitHTTPCredential(ctx, owner.ID, id, metadataChange); err != nil {
		t.Fatal(err)
	}
	list, err := store.GitHTTPCredentials(ctx, owner.ID)
	if err != nil || len(list) != 1 || list[0].ID != id || list[0].Name != metadataChange.Name {
		t.Fatalf("credential metadata read: %+v %v", list, err)
	}
	credentials, found, err := store.GitHTTPCredentialByID(ctx, owner.ID, id)
	if err != nil || !found || credentials.Token != token {
		t.Fatalf("metadata edit changed the encrypted token: %t %v", found, err)
	}
	clone := input
	clone.Token = "other-owner-fixture-git-token"
	if err := store.SaveGitHTTPCredential(ctx, other.ID, "", clone); err != nil {
		t.Fatal(err)
	}
	if err := store.query(ctx, "UPDATE "+store.credentials+" SET token_box=? WHERE owner_user_id=? AND credential_id=?", row.box, other.ID, id).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if checkout, err := store.ResolveGitHTTPSCheckout(ctx, other.ID, []string{host}); !errors.Is(err, gitcredentialstore.ErrStoreUnavailable) ||
		checkout.Credentials != nil {
		t.Fatalf("ciphertext copied across owners decrypted or returned a partial grant: %v", err)
	}
	if err := store.DeleteGitHTTPCredential(ctx, other.ID, domain.ManagedGitHTTPCredentialID); !errors.Is(err, gitcredentialstore.ErrCredentialManaged) {
		t.Fatalf("ordinary credential deletion accepted the managed identity: %v", err)
	}
	if err := store.DeleteGitHTTPCredential(ctx, other.ID, "unknown-personal-credential"); err != nil {
		t.Fatalf("deleting an unknown personal credential should be idempotent: %v", err)
	}
	for range 2 {
		if err := store.DeleteGitHTTPCredential(ctx, other.ID, id); err != nil {
			t.Fatalf("owner credential deletion or repeat failed: %v", err)
		}
	}
	if after, err := store.ResolveGitHTTPSCheckout(ctx, other.ID, []string{host}); err != nil || len(after.Credentials) != 0 {
		t.Fatalf("a deleted personal credential still affected Runner checkout: %v", err)
	}
	if after, err := store.ResolveGitHTTPSCheckout(ctx, owner.ID, []string{host}); err != nil || after.Credentials[host].Token != token {
		t.Fatalf("deleting one account's credential removed another account's authorized credential: %v", err)
	}
	oldRevision := policy.Revision
	policy.Addresses = []netip.Addr{netip.MustParseAddr("192.0.2.11")}
	if err := store.UpdatePlatformGitHTTPSHost(ctx, &policy, oldRevision); err != nil {
		t.Fatal(err)
	}
	if err := store.DeletePlatformGitHTTPSHost(ctx, host, oldRevision); !errors.Is(err, gitcredentialstore.ErrHostChanged) {
		t.Fatalf("stale host deletion changed authorization: %v", err)
	}
	if err := store.DeletePlatformGitHTTPSHost(ctx, host, policy.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveGitHTTPSCheckout(ctx, owner.ID, []string{host}); !errors.Is(err, ErrGitHTTPSOriginNotAuthorized) {
		t.Fatalf("deleted endpoint remained authorized at claim: %v", err)
	}
}

func TestScyllaExecutionNativeGitCheckoutTaskRejectsUnfrozenCoordinates(t *testing.T) {
	run := scyllaRunFixture("git-project")
	id, err := RunIDForDispatch(run.ExecutionContext.ProjectID, "git-checkout")
	if err != nil {
		t.Fatal(err)
	}
	run.ID, run.ExecutionContext.RunID = id, id
	run.WorkflowSnapshot.Status = "published"
	run.WorkflowSnapshot.SandboxSnapshot = domain.RunnerSandbox(domain.SandboxProfile{ID: "native", Name: "Native", Driver: domain.SandboxDriverNative})
	run.WorkflowSnapshot.Nodes[0].Type, run.WorkflowSnapshot.Nodes[0].Script = "script", "cat checkout/proof.txt"
	repo := domain.RepositoryContext{RepositoryID: "project-repo", Name: "Checkout", Provider: domain.RepositoryProviderHTTPS,
		CloneURL: "https://git.example.invalid/owner/repo.git", BaseBranch: "review-base", DefaultBranch: "review-base",
		WorkBranch: "feature/mantis-frozen", WorkspaceDir: "checkout"}
	run.Repository, run.Repositories = repo, []domain.RepositoryContext{repo}
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := encodeTaskInput(task)
	if err != nil || !bytes.Contains(payload, []byte(repo.CloneURL)) || !task.Invocation.VerifiedGitHTTPS ||
		task.Invocation.GitHTTPUserID != run.ExecutionContext.ResponsibleUserID || !strings.Contains(task.Command, "feature/mantis-frozen") {
		t.Fatalf("native task did not retain its frozen repository: %v", err)
	}
	task.Invocation.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{"git.example.invalid": {Token: "claim-token"}}
	task.Invocation.GitHTTPSOrigins = map[string][]string{"git.example.invalid": {"192.0.2.10"}}
	written, err := encodeTaskInput(task)
	if err != nil || !bytes.Equal(written, payload) || bytes.Contains(written, []byte("claim-token")) {
		t.Fatalf("claim-only credentials or origin leaked to queued task bytes: %v", err)
	}
	for _, change := range []func(*domain.RepositoryContext){
		func(repo *domain.RepositoryContext) { repo.CloneURL = "http://git.example.invalid/owner/repo.git" },
		func(repo *domain.RepositoryContext) {
			repo.CloneURL = "https://token@git.example.invalid/owner/repo.git"
		},
		func(repo *domain.RepositoryContext) { repo.BaseBranch = "--upload-pack=unexpected" },
		func(repo *domain.RepositoryContext) { repo.WorkspaceDir = "../wrong" },
		func(repo *domain.RepositoryContext) { repo.RequireExistingWorkBranch = true },
	} {
		changed := repo
		change(&changed)
		run.Repository, run.Repositories = changed, []domain.RepositoryContext{changed}
		if _, err := BuildFixedNativeScriptTask(run); !errors.Is(err, ErrFixedNativeScriptUnsupported) {
			t.Fatalf("native workflow accepted unsupported checkout coordinates: %v", err)
		}
	}
}

func TestScyllaNativeMRHostCredentialRequiresLiveExactAuthority(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "mr-credential-owner"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := accounts.RefreshIdentity(domain.User{LoginName: "mr-credential-other"})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := credcrypt.Parse("fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenGitHTTPSRepo(ctx, session, keyspace, accounts, keys)
	if err != nil {
		t.Fatal(err)
	}
	const host = "mr-provider.example.invalid"
	const platform = domain.GitPlatformGitLab
	secret := domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{
		Host: host, Name: "MR poll credential", Platform: platform,
	}, Token: "fixture-owned-token"}
	if err := store.SaveGitHTTPCredential(ctx, owner.ID, "", secret); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.MRHostCredential(ctx, owner.ID, host, platform); err != nil || found {
		t.Fatalf("unapproved host got an observation credential: found=%t err=%v", found, err)
	}
	policy := gitcredentialstore.HTTPSHost{Host: host, Platform: platform, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.40")}}
	if err := store.CreatePlatformGitHTTPSHost(ctx, &policy); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.MRHostCredential(ctx, other.ID, host, platform); err != nil || found {
		t.Fatalf("foreign owner got the observation credential: found=%t err=%v", found, err)
	}
	if _, found, err := store.MRHostCredential(ctx, owner.ID, host, domain.GitPlatformGitHub); err != nil || found {
		t.Fatalf("wrong provider got the observation credential: found=%t err=%v", found, err)
	}
	key, err := store.MRHostAuthorizationKey(ctx, owner.ID, host, platform)
	view, found, readErr := store.MRHostCredential(ctx, owner.ID, host, platform)
	if err != nil || key == "" || readErr != nil || !found || view.Token != secret.Token {
		t.Fatal("live owner and matching provider did not resolve an authorized credential")
	}
	secret.Token = "fixture-rotated-token"
	if err := store.SaveGitHTTPCredential(ctx, owner.ID, view.ID, secret); err != nil {
		t.Fatal(err)
	}
	newKey, err := store.MRHostAuthorizationKey(ctx, owner.ID, host, platform)
	if err != nil || newKey == "" || newKey == key {
		t.Fatal("credential rotation did not change the in-flight observation authority")
	}
	if err := store.DeletePlatformGitHTTPSHost(ctx, host, policy.Revision); err != nil {
		t.Fatal(err)
	}
	if after, err := store.MRHostAuthorizationKey(ctx, owner.ID, host, platform); err != nil || after != "" {
		t.Fatalf("withdrawn host continued to authorize observations: %v", err)
	}
}
