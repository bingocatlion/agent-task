package repo

import (
	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"errors"
	"time"
)

// Local accounts are an optional identity adapter. User IDs, permissions and
// API tokens continue to use the upstream UsersRepo and TokensRepo.
type localAccountRow struct {
	UserID       int64  `gorm:"primaryKey;autoIncrement:false"`
	PasswordHash string `gorm:"size:128;not null"`
}

func (localAccountRow) TableName() string { return "local_accounts" }

// bcrypt only uses the first 72 bytes.
const (
	MinPasswordLength = accountstore.MinPasswordLength
	MaxPasswordLength = accountstore.MaxPasswordLength
)

func (r *UsersRepo) SetLocalPassword(userID int64, password string) error {
	if _, ok, err := r.Identity(userID); err != nil {
		return err
	} else if !ok {
		return errors.New("user not found")
	}
	hash, err := accountstore.HashPassword(password)
	if err != nil {
		return err
	}
	defer clear(hash)
	return upsert(r.DB, "local_accounts", map[string]any{"user_id": userID, "password_hash": string(hash)})
}

var ErrLoginTaken = accountstore.ErrLoginTaken

func (r *UsersRepo) LocalAccountCount() (int64, error) {
	var n int64
	err := r.DB.Model(&localAccountRow{}).Count(&n).Error
	return n, err
}

// PlatformAccount is one user as listed under 平台管理 → 成员账号.
type PlatformAccount struct {
	UserID      int64  `json:"userId"`
	LoginName   string `json:"loginName"`
	ChineseName string `json:"chineseName,omitempty"`
	Admin       bool   `json:"admin"`
	// Password is false for users who sign in through GitHub or a gateway.
	Password        bool       `json:"password"`
	CodeBuddyAPIKey bool       `json:"codeBuddyApiKeyConfigured"`
	CreatedAt       *time.Time `json:"createdAt,omitempty"`
}

// ListPlatformAccounts lists every user, oldest first.
func (r *UsersRepo) ListPlatformAccounts() ([]PlatformAccount, error) {
	var rows []struct {
		ID           int64
		LoginName    string
		ChineseName  string
		PlatformRole string
		CreatedAt    *time.Time
		HasPassword  bool
		HasKey       bool
	}
	err := r.DB.Raw(`SELECT u.id, u.login_name, u.chinese_name, u.platform_role, u.created_at,
		(l.user_id IS NOT NULL) AS has_password,
		(c.codebuddy_api_key IS NOT NULL AND c.codebuddy_api_key <> '') AS has_key
		FROM users u
		LEFT JOIN local_accounts l ON l.user_id = u.id
		LEFT JOIN user_configs c ON c.user_id = u.id
		ORDER BY u.id ASC`).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]PlatformAccount, 0, len(rows))
	for _, row := range rows {
		out = append(out, PlatformAccount{
			UserID: row.ID, LoginName: row.LoginName, ChineseName: row.ChineseName,
			Admin:    IsAllowlistedPlatformAdmin(row.LoginName) || domain.IsPlatformAdmin(domain.User{PlatformRole: row.PlatformRole}),
			Password: row.HasPassword, CodeBuddyAPIKey: row.HasKey, CreatedAt: row.CreatedAt,
		})
	}
	return out, nil
}

// CreateLocalAccount registers a new password account; it never takes over an
// existing user row.
func (r *UsersRepo) CreateLocalAccount(login, password string, admin bool) (domain.User, error) {
	user, _, err := r.createLocalAccount(login, password, admin, nil)
	return user, err
}

func (r *UsersRepo) CheckLocalPassword(userID int64, password string) bool {
	var row localAccountRow
	err := r.DB.Where("user_id = ?", userID).First(&row).Error
	if err != nil {
		row.PasswordHash = ""
	}
	return accountstore.CheckPassword(row.PasswordHash, password)
}
