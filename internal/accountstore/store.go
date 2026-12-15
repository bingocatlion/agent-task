// SPDX-License-Identifier: GPL-3.0-only

// Package accountstore defines the execution authentication persistence boundary.
package accountstore

import (
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"

	"golang.org/x/crypto/bcrypt"
)

// bcrypt uses at most 72 bytes.
const (
	MinPasswordLength = 6
	MaxPasswordLength = 72
)

var (
	ErrLoginTaken       = errors.New("login already exists")
	ErrSignupClosed     = errors.New("local signup is disabled")
	ErrIdentityMismatch = errors.New("execution identity does not match the current account")
	ErrPasswordLength   = fmt.Errorf("password must contain %d–%d bytes", MinPasswordLength, MaxPasswordLength)
)

type SignupPolicy struct {
	AllowSignup    bool
	AllowBootstrap bool
}

type Store interface {
	// Identity reads only public profile and authorization data.
	Identity(id int64) (domain.User, bool, error)
	IdentityByLogin(login string) (domain.User, bool, error)
	// RefreshIdentity reconciles a verified provider identity without replacing
	// stored roles, passwords, or provider credentials.
	RefreshIdentity(user domain.User) (domain.User, error)
	NeedsLocalBootstrap() (bool, error)
	// RegisterLocalAccount applies bootstrap policy and creates a new identity
	// and password atomically. It never upgrades an existing provider account.
	RegisterLocalAccount(login, password string, policy SignupPolicy) (domain.User, bool, error)
	CheckLocalPassword(id int64, password string) bool
}

func CanonicalLogin(login string) string {
	return strings.ToLower(strings.TrimSpace(login))
}

func HashPassword(password string) ([]byte, error) {
	if len(password) < MinPasswordLength || len(password) > MaxPasswordLength {
		return nil, ErrPasswordLength
	}
	return bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
}

var dummyPasswordHash, _ = bcrypt.GenerateFromPassword([]byte("unused-account-password"), bcrypt.DefaultCost)

// CheckPassword performs bcrypt work even when an account has no local hash.
func CheckPassword(hash, password string) bool {
	if hash == "" {
		_ = bcrypt.CompareHashAndPassword(dummyPasswordHash, []byte(password))
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

// EvaluationAccounts loads the actor and personal CLI credentials needed by
// evaluation. Identity remains the public profile and authorization projection.
type EvaluationAccounts interface {
	ReadRunEvalAccount(id int64) (domain.User, bool, error)
}
