// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"gorm.io/gorm"
)

var _ accountstore.Store = (*UsersRepo)(nil)
var _ accountstore.ProviderAccounts = (*UsersRepo)(nil)

const authIdentityColumns = "id, login_name, staff_id, chinese_name, dept_id, dept_name, platform_role, created_at, updated_at"

func identityDomain(row userRow) domain.User {
	user := domain.User{
		ID: row.ID, StaffID: row.StaffID, LoginName: row.LoginName, ChineseName: row.ChineseName,
		DeptID: row.DeptID, DeptName: row.DeptName, PlatformRole: row.PlatformRole,
	}
	if row.Created != nil {
		user.CreatedAt = *row.Created
	}
	if row.Updated != nil {
		user.UpdatedAt = *row.Updated
	}
	return user
}

func readIdentity(q *gorm.DB) (domain.User, bool, error) {
	var row userRow
	if err := q.Select(authIdentityColumns).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.User{}, false, nil
		}
		return domain.User{}, false, err
	}
	return identityDomain(row), true, nil
}

func (r *UsersRepo) Identity(id int64) (domain.User, bool, error) {
	if id <= 0 {
		return domain.User{}, false, nil
	}
	return readIdentity(r.DB.Where("id = ?", id))
}

func (r *UsersRepo) IdentityByLogin(login string) (domain.User, bool, error) {
	if accountstore.CanonicalLogin(login) == "" {
		return domain.User{}, false, nil
	}
	return readIdentity(r.identityLoginQuery(r.DB, login))
}

func (r *UsersRepo) identityLoginQuery(db *gorm.DB, login string) *gorm.DB {
	login = strings.TrimSpace(login)
	if r.isMySQL() {
		return db.Where("login_name = ?", login)
	}
	return db.Where("LOWER(login_name) = LOWER(?)", login)
}

func (r *UsersRepo) RefreshIdentity(user domain.User) (domain.User, error) {
	login := strings.TrimSpace(user.LoginName)
	if login == "" {
		return domain.User{}, accountstore.ErrIdentityMismatch
	}
	var saved domain.User
	err := r.accountWrite(func(tx *gorm.DB) error {
		old, exists, err := readIdentity(r.identityLoginQuery(tx, login))
		if err != nil {
			return err
		}
		if user.ID > 0 && (!exists || user.ID != old.ID) {
			return accountstore.ErrIdentityMismatch
		}
		now := time.Now().UTC()
		row := userRow{LoginName: login, ChineseName: user.ChineseName, StaffID: user.StaffID, DeptID: user.DeptID, DeptName: user.DeptName, Created: &now, Updated: &now}
		if exists {
			if err := tx.Model(&userRow{}).Where("id = ?", old.ID).Updates(map[string]any{
				"chinese_name": row.ChineseName, "staff_id": row.StaffID, "dept_id": row.DeptID, "dept_name": row.DeptName, "updated_at": now,
			}).Error; err != nil {
				return err
			}
			old.ChineseName, old.StaffID, old.DeptID, old.DeptName, old.UpdatedAt = row.ChineseName, row.StaffID, row.DeptID, row.DeptName, now
			saved = old
			return nil
		}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		saved = identityDomain(row)
		return nil
	})
	return saved, err
}

func (r *UsersRepo) NeedsLocalBootstrap() (bool, error) {
	return needsLocalBootstrap(r.DB)
}

func needsLocalBootstrap(db *gorm.DB) (bool, error) {
	var enrolled bool
	err := db.Raw(`SELECT EXISTS(SELECT 1 FROM local_accounts) OR
		EXISTS(SELECT 1 FROM users WHERE LOWER(TRIM(platform_role)) = ?)`, domain.PlatformRoleAdmin).Scan(&enrolled).Error
	return !enrolled, err
}

func (r *UsersRepo) RegisterLocalAccount(login, password string, policy accountstore.SignupPolicy) (domain.User, bool, error) {
	if !policy.AllowSignup && !policy.AllowBootstrap {
		return domain.User{}, false, accountstore.ErrSignupClosed
	}
	return r.createLocalAccount(login, password, false, &policy)
}

func (r *UsersRepo) createLocalAccount(login, password string, admin bool, policy *accountstore.SignupPolicy) (domain.User, bool, error) {
	login = strings.TrimSpace(login)
	if login == "" {
		return domain.User{}, false, accountstore.ErrIdentityMismatch
	}
	hash, err := accountstore.HashPassword(password)
	if err != nil {
		return domain.User{}, false, err
	}
	defer clear(hash)
	var saved domain.User
	var bootstrap bool
	err = r.accountWrite(func(tx *gorm.DB) error {
		if policy != nil {
			if policy.AllowBootstrap {
				var err error
				bootstrap, err = needsLocalBootstrap(tx)
				if err != nil {
					return err
				}
			}
			if !bootstrap && !policy.AllowSignup {
				return accountstore.ErrSignupClosed
			}
		}
		if _, exists, err := readIdentity(r.identityLoginQuery(tx, login)); err != nil {
			return err
		} else if exists {
			return accountstore.ErrLoginTaken
		}
		now := time.Now().UTC()
		row := userRow{LoginName: login, ChineseName: login, Created: &now, Updated: &now}
		if admin || bootstrap || IsAllowlistedPlatformAdmin(login) {
			row.PlatformRole = domain.PlatformRoleAdmin
		}
		if err := tx.Create(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				return accountstore.ErrLoginTaken
			}
			return err
		}
		if err := tx.Create(&localAccountRow{UserID: row.ID, PasswordHash: string(hash)}).Error; err != nil {
			return err
		}
		saved = identityDomain(row)
		return nil
	})
	if err != nil {
		return domain.User{}, false, err
	}
	return saved, bootstrap, nil
}

// accountWrite serializes signup and provider identity inserts. The audited
// SQLite connection starts an immediate write transaction, and the network
// databases use a database-scoped advisory lock.
func (r *UsersRepo) accountWrite(write func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db := r.DB.WithContext(ctx)
	if r.isMySQL() {
		const key = "SHA2(CONCAT(DATABASE(), ':mantis-execution-accounts'), 256)"
		return db.Connection(func(conn *gorm.DB) error {
			// Keep the dedicated connection while giving the lock statements
			// and the business transaction independent query state.
			session := conn.Session(&gorm.Session{NewDB: true})
			var acquired sql.NullInt64
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				var released sql.NullInt64
				err := session.WithContext(cleanup).Raw("SELECT RELEASE_LOCK(" + key + ")").Row().Scan(&released)
				if err != nil || acquired.Valid && acquired.Int64 == 1 && (!released.Valid || released.Int64 != 1) {
					// Do not return a possibly still-locked session to the pool.
					if sqlConn, ok := conn.Statement.ConnPool.(*sql.Conn); ok {
						_ = sqlConn.Raw(func(any) error { return driver.ErrBadConn })
					}
				}
			}()
			if err := session.Raw("SELECT GET_LOCK(" + key + ", 5)").Row().Scan(&acquired); err != nil {
				return err
			}
			if !acquired.Valid || acquired.Int64 != 1 {
				return errors.New("execution account registration lock is unavailable")
			}
			return session.Transaction(write)
		})
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if r.isPostgres() {
			const accountLock int64 = 0x4d616e7469731002
			if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", accountLock).Error; err != nil {
				return err
			}
		}
		return write(tx)
	})
}
