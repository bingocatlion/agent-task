// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
)

type gitHTTPPersonalAccounts struct{ users *UsersRepo }

func (r *UsersRepo) PersonalGitHTTPStorage() gitcredentialstore.PersonalStore {
	if r == nil {
		return nil
	}
	return gitHTTPPersonalAccounts{users: r}
}

func (a gitHTTPPersonalAccounts) GitHTTPCredentials(_ context.Context, userID int64) ([]domain.GitHTTPCredential, error) {
	return a.users.GitHTTPCredentials(userID)
}

func (a gitHTTPPersonalAccounts) SaveGitHTTPCredential(_ context.Context, userID int64, id string, credential domain.GitHTTPCredentialSecret) error {
	return a.users.SaveGitHTTPCredential(userID, id, credential)
}

func (a gitHTTPPersonalAccounts) DeleteGitHTTPCredential(_ context.Context, userID int64, id string) error {
	return a.users.DeleteGitHTTPCredential(userID, id)
}

func (a gitHTTPPersonalAccounts) GitHTTPCredentialByID(ctx context.Context, userID int64, id string) (domain.GitHTTPCredentialSecret, bool, error) {
	credential, found := a.users.GitHTTPCredentialByID(ctx, userID, id)
	return credential, found, ctx.Err()
}
