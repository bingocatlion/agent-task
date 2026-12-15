package repo

import (
	"context"
	"crypto/rand"
	"errors"

	"agentflow/internal/gitcredentialstore"

	"gorm.io/gorm"
)

// GitHTTPHostTrustRepo stores administrator approval for plaintext Git endpoints.
type GitHTTPHostTrustRepo struct {
	*deps
}

var ErrGitHTTPHostChanged = gitcredentialstore.ErrHTTPHostChanged

type PlatformGitHTTPHost struct {
	Host     string `json:"host" gorm:"type:varchar(260);primaryKey"`
	Revision string `json:"revision" gorm:"type:varchar(64);not null"`
}

func (PlatformGitHTTPHost) TableName() string { return "platform_git_http_hosts" }

func (r *GitHTTPHostTrustRepo) ListPlatformGitHTTPHosts(ctx context.Context) ([]PlatformGitHTTPHost, error) {
	hosts := []PlatformGitHTTPHost{}
	err := r.DB.WithContext(ctx).Order("host").Find(&hosts).Error
	return hosts, err
}

func (r *GitHTTPHostTrustRepo) CreatePlatformGitHTTPHost(ctx context.Context, entry *PlatformGitHTTPHost) error {
	entry.Revision = rand.Text()
	return r.DB.WithContext(ctx).Create(entry).Error
}

func (r *GitHTTPHostTrustRepo) DeletePlatformGitHTTPHost(ctx context.Context, host, expected string) error {
	result := r.DB.WithContext(ctx).Where(platformGitHostRevisionWhere(r.DB), host, host, expected).Delete(&PlatformGitHTTPHost{})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrGitHTTPHostChanged
	}
	return nil
}

// PlatformGitHTTPHostAuthorized checks a canonical HTTP host and port.
func (r *GitHTTPHostTrustRepo) PlatformGitHTTPHostAuthorized(ctx context.Context, authority string) (bool, error) {
	var entry PlatformGitHTTPHost
	err := r.DB.WithContext(ctx).Select("host").Where("host = ?", authority).Take(&entry).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return err == nil && entry.Host == authority, err
}

// HTTPHostStorage exposes explicit plaintext approval without a SQL row type.
func (r *GitHTTPHostTrustRepo) HTTPHostStorage() gitcredentialstore.HTTPHosts {
	return sqlHTTPHostStorage{r}
}

type sqlHTTPHostStorage struct{ *GitHTTPHostTrustRepo }

var _ gitcredentialstore.HTTPHosts = sqlHTTPHostStorage{}

func (r sqlHTTPHostStorage) ListPlatformGitHTTPHosts(ctx context.Context) ([]gitcredentialstore.HTTPHost, error) {
	rows, err := r.GitHTTPHostTrustRepo.ListPlatformGitHTTPHosts(ctx)
	entries := make([]gitcredentialstore.HTTPHost, len(rows))
	for i, row := range rows {
		entries[i] = gitcredentialstore.HTTPHost(row)
	}
	return entries, err
}

func (r sqlHTTPHostStorage) CreatePlatformGitHTTPHost(ctx context.Context, entry *gitcredentialstore.HTTPHost) error {
	row := PlatformGitHTTPHost(*entry)
	err := r.GitHTTPHostTrustRepo.CreatePlatformGitHTTPHost(ctx, &row)
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return gitcredentialstore.ErrHTTPHostExists
	}
	if err == nil {
		entry.Revision = row.Revision
	}
	return err
}
