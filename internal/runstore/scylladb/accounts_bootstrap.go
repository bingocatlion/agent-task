// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	bootstrapKey           = "first-platform-account"
	bootstrapReserved      = "reserved"
	bootstrapDone          = "done"
	bootstrapLocalAdmin    = "local-admin"
	bootstrapLocalMember   = "local-member"
	bootstrapProviderAdmin = "provider-admin"
)

type accountBootstrap struct {
	id, version      int64
	state, mode      string
	nonce, operation gocql.UUID
}

func (r *AccountsRepo) readBootstrap(ctx context.Context) (accountBootstrap, error) {
	const columns = `bootstrap_state, bootstrap_mode, account_id, account_nonce, bootstrap_version, operation_id`
	var row accountBootstrap
	err := r.query(ctx, `SELECT `+columns+` FROM `+r.bootstrapTable+` WHERE bootstrap_key = ?`, bootstrapKey).Consistency(gocql.LocalSerial).
		Scan(&row.state, &row.mode, &row.id, &row.nonce, &row.version, &row.operation)
	if errors.Is(err, gocql.ErrNotFound) {
		return accountBootstrap{}, nil
	}
	if err != nil {
		return accountBootstrap{}, errors.New("could not read ScyllaDB account bootstrap state")
	}
	if row.id <= 0 || row.id > maxAccountID || row.nonce == (gocql.UUID{}) || row.operation == (gocql.UUID{}) ||
		row.state != bootstrapReserved && row.state != bootstrapDone || row.state == bootstrapReserved && row.version != 1 ||
		row.state == bootstrapDone && row.version != 2 || row.mode != bootstrapLocalAdmin && row.mode != bootstrapLocalMember && row.mode != bootstrapProviderAdmin {
		return accountBootstrap{}, accountstore.ErrIdentityMismatch
	}
	return row, nil
}

func (r *AccountsRepo) bootstrap(ctx context.Context) (accountBootstrap, error) {
	if r.bootstrapClosed.Load() {
		return accountBootstrap{state: bootstrapDone}, nil
	}
	row, err := r.readBootstrap(ctx)
	if err == nil && row.state == bootstrapDone {
		r.bootstrapClosed.Store(true)
	}
	return row, err
}

func (r *AccountsRepo) writeBootstrap(ctx context.Context, row accountBootstrap, complete bool) (bool, error) {
	operation, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	state, version := bootstrapReserved, int64(1)
	var applied bool
	if complete {
		state, version = bootstrapDone, 2
		query := `UPDATE ` + r.bootstrapTable + ` SET bootstrap_state = ?, bootstrap_version = ?, operation_id = ?
			WHERE bootstrap_key = ? IF bootstrap_version = ? AND account_id = ? AND account_nonce = ?`
		applied, err = r.cas(ctx, query, state, version, operation, bootstrapKey, row.version, row.id, row.nonce)
	} else {
		query := `INSERT INTO ` + r.bootstrapTable + ` (bootstrap_key, bootstrap_state, bootstrap_mode, account_id,
			account_nonce, bootstrap_version, operation_id) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
		applied, err = r.cas(ctx, query, bootstrapKey, state, row.mode, row.id, row.nonce, version, operation)
	}
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, readErr := r.readBootstrap(proof)
	if readErr == nil && current.operation == operation && current.id == row.id && current.nonce == row.nonce &&
		current.mode == row.mode && current.version == version && current.state == state {
		return true, nil
	}
	return false, errAccountCommitUnknown
}

func (r *AccountsRepo) finishBootstrap(ctx context.Context, receipt accountBootstrap) error {
	for range accountWriteLimit {
		row, err := r.readAccount(ctx, receipt.id, false)
		if err != nil {
			return err
		}
		if row.nonce != receipt.nonce || row.state != accountActive && row.state != accountStaged {
			return accountstore.ErrIdentityMismatch
		}
		if row.profile.BootstrapApplied && (row.state != accountActive ||
			(receipt.mode == bootstrapProviderAdmin) != (row.kind == accountProvider)) {
			return accountstore.ErrIdentityMismatch
		}
		if !row.profile.BootstrapApplied {
			switch receipt.mode {
			case bootstrapLocalAdmin:
				if row.kind != accountLocal || row.state != accountStaged || !row.profile.BootstrapAllowed {
					return accountstore.ErrIdentityMismatch
				}
				row.profile.PlatformRole = domain.PlatformRoleAdmin
			case bootstrapLocalMember:
				if row.kind != accountLocal || row.state != accountStaged || !row.profile.SignupAllowed {
					return accountstore.ErrIdentityMismatch
				}
			case bootstrapProviderAdmin:
				if row.kind != accountProvider || row.state != accountActive {
					return accountstore.ErrIdentityMismatch
				}
				row.profile.PlatformRole = domain.PlatformRoleAdmin
			default:
				return accountstore.ErrIdentityMismatch
			}
			row.profile.BootstrapApplied = true
			activateAccount(&row)
			applied, err := r.writeAccount(ctx, row, false)
			if err != nil {
				return err
			}
			if !applied {
				continue
			}
		}
		applied, err := r.writeBootstrap(ctx, receipt, true)
		if err != nil {
			return err
		}
		if !applied {
			current, err := r.readBootstrap(ctx)
			if err != nil {
				return err
			}
			if current.state != bootstrapDone || current.id != receipt.id || current.nonce != receipt.nonce || current.mode != receipt.mode {
				return accountstore.ErrIdentityMismatch
			}
		}
		r.bootstrapClosed.Store(true)
		return nil
	}
	return errAccountChanged
}

func activateAccount(row *accountRow) {
	row.state = accountActive
	row.profile.SignupAllowed, row.profile.BootstrapAllowed = false, false
	row.profile.UpdatedAt = laterTime(row.profile.UpdatedAt, time.Now().UTC())
}

func (r *AccountsRepo) NeedsLocalBootstrap() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.bootstrap(ctx)
	if err != nil {
		return false, err
	}
	if row.state == bootstrapReserved {
		return false, r.finishBootstrap(ctx, row)
	}
	return row.state == "", nil
}

func (r *AccountsRepo) RegisterLocalAccount(login, password string, policy accountstore.SignupPolicy) (domain.User, bool, error) {
	canonical, valid := accountLogin(login)
	if !valid {
		return domain.User{}, false, accountstore.ErrIdentityMismatch
	}
	if !policy.AllowSignup && !policy.AllowBootstrap {
		return domain.User{}, false, accountstore.ErrSignupClosed
	}
	if len(password) < accountstore.MinPasswordLength || len(password) > accountstore.MaxPasswordLength {
		return domain.User{}, false, accountstore.ErrPasswordLength
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	for range accountWriteLimit {
		row, err := r.findAccount(ctx, canonical, true)
		if err != nil {
			return domain.User{}, false, err
		}
		switch row.state {
		case accountActive:
			clear(row.hash)
			if !policy.AllowSignup {
				boot, err := r.bootstrap(ctx)
				if err != nil {
					return domain.User{}, false, err
				}
				if boot.state != "" {
					return domain.User{}, false, accountstore.ErrSignupClosed
				}
			}
			return domain.User{}, false, accountstore.ErrLoginTaken
		case accountStaged:
			matches := accountstore.CheckPassword(string(row.hash), password)
			clear(row.hash)
			if matches {
				return r.enrollStaged(ctx, row)
			}
			retired, err := r.resolveAbandonedStage(ctx, row)
			if err != nil {
				return domain.User{}, false, err
			}
			if retired {
				continue
			}
			return domain.User{}, false, accountstore.ErrLoginTaken
		}
		boot, err := r.bootstrap(ctx)
		if err != nil {
			return domain.User{}, false, err
		}
		if boot.state == bootstrapReserved {
			if err := r.finishBootstrap(ctx, boot); err != nil {
				return domain.User{}, false, err
			}
			continue
		}
		state := accountStaged
		if boot.state == bootstrapDone {
			if !policy.AllowSignup {
				return domain.User{}, false, accountstore.ErrSignupClosed
			}
			state = accountActive
		}
		row, err = newAccount(row, canonical, accountLocal, state, strings.TrimSpace(login))
		if err != nil {
			return domain.User{}, false, err
		}
		row.profile.ChineseName = row.profile.LoginName
		row.profile.SignupAllowed = state == accountStaged && policy.AllowSignup
		row.profile.BootstrapAllowed = state == accountStaged && policy.AllowBootstrap
		row.hash, err = accountstore.HashPassword(password)
		if err != nil {
			return domain.User{}, false, err
		}
		applied, err := r.writeAccount(ctx, row, true)
		clear(row.hash)
		if err != nil {
			return domain.User{}, false, err
		}
		if !applied {
			continue
		}
		if state == accountActive {
			return row.identity(), false, nil
		}
		return r.enrollStaged(ctx, row)
	}
	return domain.User{}, false, errAccountChanged
}

func (r *AccountsRepo) enrollStaged(ctx context.Context, candidate accountRow) (domain.User, bool, error) {
	for range accountWriteLimit {
		boot, err := r.bootstrap(ctx)
		if err != nil {
			return domain.User{}, false, err
		}
		if boot.state == "" {
			mode := bootstrapLocalMember
			if candidate.profile.BootstrapAllowed {
				mode = bootstrapLocalAdmin
			}
			intent := accountBootstrap{id: candidate.id, nonce: candidate.nonce, mode: mode, version: 1, state: bootstrapReserved}
			applied, err := r.writeBootstrap(ctx, intent, false)
			if err != nil {
				return domain.User{}, false, err
			}
			if !applied {
				continue
			}
			boot = intent
		}
		if boot.state == bootstrapReserved {
			if err := r.finishBootstrap(ctx, boot); err != nil {
				return domain.User{}, false, err
			}
		}
		current, err := r.readAccount(ctx, candidate.id, false)
		if err != nil {
			return domain.User{}, false, err
		}
		if current.nonce != candidate.nonce || current.kind != accountLocal {
			return domain.User{}, false, accountstore.ErrLoginTaken
		}
		if current.state == accountActive {
			user := current.identity()
			return user, domain.IsPlatformAdmin(user), nil
		}
		if !current.profile.SignupAllowed {
			if _, err := r.retireStage(ctx, current); err != nil {
				return domain.User{}, false, err
			}
			return domain.User{}, false, accountstore.ErrSignupClosed
		}
		activateAccount(&current)
		saved, err := r.writeAccount(ctx, current, false)
		if err != nil {
			return domain.User{}, false, err
		}
		if saved {
			return current.identity(), false, nil
		}
	}
	return domain.User{}, false, errAccountChanged
}

func (r *AccountsRepo) resolveAbandonedStage(ctx context.Context, row accountRow) (bool, error) {
	boot, err := r.bootstrap(ctx)
	if err != nil || boot.state == "" {
		return false, err
	}
	if boot.state == bootstrapReserved {
		if err := r.finishBootstrap(ctx, boot); err != nil {
			return false, err
		}
	}
	current, err := r.readAccount(ctx, row.id, false)
	if err != nil || current.nonce != row.nonce {
		return false, err
	}
	if current.state == accountRetired {
		return true, nil
	}
	if current.state != accountStaged {
		return false, nil
	}
	if !current.profile.SignupAllowed {
		return r.retireStage(ctx, current)
	}
	activateAccount(&current)
	_, err = r.writeAccount(ctx, current, false)
	return false, err
}

func (r *AccountsRepo) retireStage(ctx context.Context, row accountRow) (bool, error) {
	row.state, row.kind, row.profile, row.hash = accountRetired, "", accountProfile{}, nil
	return r.writeAccount(ctx, row, true)
}

// SetUserPlatformRole is a privileged operator operation. Provider and local
// authentication do not use it to reconcile an identity.
func (r *AccountsRepo) SetUserPlatformRole(id int64, role string) error {
	role = accountstore.CanonicalLogin(role)
	if id <= 0 || id > maxAccountID || role != "" && role != domain.PlatformRoleAdmin {
		return accountstore.ErrIdentityMismatch
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	for range accountWriteLimit {
		row, err := r.readAccount(ctx, id, false)
		if err != nil {
			return err
		}
		if row.state != accountActive {
			return accountstore.ErrIdentityMismatch
		}
		boot, err := r.bootstrap(ctx)
		if err != nil {
			return err
		}
		if boot.state == bootstrapReserved {
			if err := r.finishBootstrap(ctx, boot); err != nil {
				return err
			}
			continue
		}
		if boot.state == "" && role == domain.PlatformRoleAdmin {
			if row.kind != accountProvider {
				return accountstore.ErrIdentityMismatch
			}
			intent := accountBootstrap{id: row.id, nonce: row.nonce, mode: bootstrapProviderAdmin, version: 1, state: bootstrapReserved}
			applied, err := r.writeBootstrap(ctx, intent, false)
			if err != nil {
				return err
			}
			if applied {
				return r.finishBootstrap(ctx, intent)
			}
			continue
		}
		if row.profile.PlatformRole == role {
			return nil
		}
		row.profile.PlatformRole = role
		row.profile.UpdatedAt = laterTime(row.profile.UpdatedAt, time.Now().UTC())
		saved, err := r.writeAccount(ctx, row, false)
		if err != nil || saved {
			return err
		}
	}
	return errAccountChanged
}
