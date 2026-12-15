package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitwork"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type httpsHostTrustHandlers struct {
	*deps
	hosts    gitcredentialstore.HTTPSHosts
	lookupIP func(context.Context, string, string) ([]netip.Addr, error)
}

func (h *httpsHostTrustHandlers) list(c *gin.Context) {
	if !h.isPlatformAdmin(c.Request) {
		c.JSON(http.StatusForbidden, gin.H{"error": "只有平台管理员可以管理 Git HTTPS 主机授权"})
		return
	}
	hosts, err := h.hosts.ListPlatformGitHTTPSHosts(c.Request.Context())
	if err != nil {
		respond(c, err)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, hosts)
}

func (h *httpsHostTrustHandlers) choices(c *gin.Context) {
	if user, ok := h.requestUser(c.Request, true); !ok || user.ID <= 0 {
		c.JSON(http.StatusForbidden, gin.H{"error": "请先登录"})
		return
	}
	hosts, err := h.hosts.GitHTTPSHostChoices(c.Request.Context())
	if err != nil {
		respond(c, err)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, hosts)
}

func readGitHTTPSHost(c *gin.Context) (gitcredentialstore.HTTPSHost, bool) {
	var entry gitcredentialstore.HTTPSHost
	if !decodeLimit(c, &entry, 16<<10) {
		return entry, false
	}
	if host := c.Param("host"); host != "" {
		entry.Host = host
	}
	host, err := gitwork.HTTPSHostScope(entry.Host)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return entry, false
	}
	platform, ok := domain.NormalizeGitPlatform(entry.Platform)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择 Git 托管平台"})
		return entry, false
	}
	entry.Host, entry.Platform, entry.Revision = host, platform, ""
	return entry, true
}

func (h *httpsHostTrustHandlers) preview(c *gin.Context) {
	if !h.platformAdminWrite(c) {
		return
	}
	entry, ok := readGitHTTPSHost(c)
	if !ok {
		return
	}
	status := http.StatusBadRequest
	var err error
	if entry.Addresses == nil {
		hostname := (&url.URL{Host: entry.Host}).Hostname()
		if literal, parseErr := netip.ParseAddr(hostname); parseErr == nil {
			entry.Addresses = []netip.Addr{literal}
		} else {
			status = http.StatusBadGateway
			ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
			defer cancel()
			entry.Addresses, err = h.lookupIP(ctx, "ip", hostname)
		}
	}
	if err == nil {
		entry.Addresses, err = gitcredentialstore.ApprovedHTTPSAddresses(entry.Host, entry.Addresses)
	}
	if err != nil {
		message := err.Error()
		if status == http.StatusBadGateway {
			message = "平台无法解析可授权的 Git 主机地址，请检查服务端 DNS"
		}
		c.JSON(status, gin.H{"error": message})
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, entry)
}

func (h *httpsHostTrustHandlers) save(c *gin.Context) {
	if !h.platformAdminWrite(c) {
		return
	}
	entry, ok := readGitHTTPSHost(c)
	if !ok {
		return
	}
	addresses, err := gitcredentialstore.ApprovedHTTPSAddresses(entry.Host, entry.Addresses)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	entry.Addresses = addresses
	ctx := c.Request.Context()
	status := http.StatusCreated
	if c.Request.Method == http.MethodPost {
		err = h.hosts.CreatePlatformGitHTTPSHost(ctx, &entry)
	} else {
		revision, ok := readPlatformGitHostRevision(c)
		if !ok {
			return
		}
		err = h.hosts.UpdatePlatformGitHTTPSHost(ctx, &entry, revision)
		status = http.StatusOK
	}
	if err != nil {
		respondGitHTTPSHostWriteError(c, err)
		return
	}
	c.Header("ETag", strconv.Quote(entry.Revision))
	c.JSON(status, entry)
}

func (h *httpsHostTrustHandlers) remove(c *gin.Context) {
	if !h.platformAdminWrite(c) {
		return
	}
	host, err := gitwork.HTTPSHostScope(c.Param("host"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	revision, ok := readPlatformGitHostRevision(c)
	if !ok {
		return
	}
	if err := h.hosts.DeletePlatformGitHTTPSHost(c.Request.Context(), host, revision); err != nil {
		respondGitHTTPSHostWriteError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func respondGitHTTPSHostWriteError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, gorm.ErrDuplicatedKey), errors.Is(err, gitcredentialstore.ErrHostExists):
		c.JSON(http.StatusConflict, gin.H{"error": "该 HTTPS 主机已登记，请更新现有授权"})
	case errors.Is(err, repo.ErrGitHTTPSHostChanged), errors.Is(err, gitcredentialstore.ErrHostChanged):
		c.JSON(http.StatusPreconditionFailed, gin.H{
			"code":  "https_host_trust_changed",
			"error": "主机授权已变更，请刷新后重试",
		})
	case errors.Is(err, gitcredentialstore.ErrStoreUnavailable):
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
	default:
		respond(c, err)
	}
}

type sqlHTTPSHostStorage struct {
	*repo.HTTPSHostTrustRepo
}

func (r sqlHTTPSHostStorage) ListPlatformGitHTTPSHosts(ctx context.Context) ([]gitcredentialstore.HTTPSHost, error) {
	rows, err := r.HTTPSHostTrustRepo.ListPlatformGitHTTPSHosts(ctx)
	out := make([]gitcredentialstore.HTTPSHost, 0, len(rows))
	for _, row := range rows {
		out = append(out, gitcredentialstore.HTTPSHost(row))
	}
	return out, err
}

func (r sqlHTTPSHostStorage) GitHTTPSHostChoices(ctx context.Context) ([]gitcredentialstore.HTTPSHostChoice, error) {
	rows, err := r.HTTPSHostTrustRepo.GitHTTPSHostChoices(ctx)
	out := make([]gitcredentialstore.HTTPSHostChoice, 0, len(rows))
	for _, row := range rows {
		out = append(out, gitcredentialstore.HTTPSHostChoice(row))
	}
	return out, err
}

func (r sqlHTTPSHostStorage) CreatePlatformGitHTTPSHost(ctx context.Context, entry *gitcredentialstore.HTTPSHost) error {
	legacy := repo.PlatformGitHTTPSHost(*entry)
	if err := r.HTTPSHostTrustRepo.CreatePlatformGitHTTPSHost(ctx, &legacy); err != nil {
		return err
	}
	entry.Revision = legacy.Revision
	return nil
}

func (r sqlHTTPSHostStorage) UpdatePlatformGitHTTPSHost(ctx context.Context, entry *gitcredentialstore.HTTPSHost, expected string) error {
	legacy := repo.PlatformGitHTTPSHost(*entry)
	if err := r.HTTPSHostTrustRepo.UpdatePlatformGitHTTPSHost(ctx, &legacy, expected); err != nil {
		return err
	}
	entry.Revision = legacy.Revision
	return nil
}
