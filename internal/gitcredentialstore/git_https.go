// SPDX-License-Identifier: GPL-3.0-only

package gitcredentialstore

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"agentflow/internal/domain"
)

var (
	ErrCredentialExists  = errors.New("该主机已有访问令牌，请编辑现有凭据")
	ErrTokenRequired     = errors.New("添加凭据时请填写访问令牌")
	ErrCredentialMissing = errors.New("此主机的访问令牌已不存在")
	ErrCredentialManaged = errors.New("内部托管凭据由平台维护，不能在这里修改或删除")
	ErrHostExists        = errors.New("该 HTTPS 主机已登记，请更新现有授权")
	ErrHostChanged       = errors.New("platform Git HTTPS host authorization changed")
	ErrStoreUnavailable  = errors.New("暂时无法读取或更新 Git HTTPS 存储")
)

type HTTPSHost struct {
	Host      string       `json:"host"`
	Platform  string       `json:"platform"`
	Addresses []netip.Addr `json:"addresses"`
	Revision  string       `json:"revision"`
}

type HTTPSHostChoice struct {
	Host     string `json:"host"`
	Platform string `json:"platform"`
}

// Checkout carries only the exact authorities requested for one Runner claim.
// An origin without an explicit address list uses the Runner's default policy.
type Checkout struct {
	Credentials map[string]domain.GitHTTPExecutionCredential
	Origins     map[string][]string
}

type HTTPSHosts interface {
	ListPlatformGitHTTPSHosts(context.Context) ([]HTTPSHost, error)
	GitHTTPSHostChoices(context.Context) ([]HTTPSHostChoice, error)
	CreatePlatformGitHTTPSHost(context.Context, *HTTPSHost) error
	UpdatePlatformGitHTTPSHost(context.Context, *HTTPSHost, string) error
	DeletePlatformGitHTTPSHost(context.Context, string, string) error
	PlatformGitHTTPSAddresses(context.Context, string) ([]netip.Addr, error)
}

// PersonalStore manages the credentials belonging to an execution account.
type PersonalStore interface {
	GitHTTPCredentials(context.Context, int64) ([]domain.GitHTTPCredential, error)
	SaveGitHTTPCredential(context.Context, int64, string, domain.GitHTTPCredentialSecret) error
	DeleteGitHTTPCredential(context.Context, int64, string) error
	GitHTTPCredentialByID(context.Context, int64, string) (domain.GitHTTPCredentialSecret, bool, error)
}

type HTTPSExecutionCredentials interface {
	GitHTTPCredentialForHost(context.Context, int64, string) (domain.GitHTTPCredentialSecret, bool)
	GitHTTPCredentialSecrets(context.Context, int64) map[string]domain.GitHTTPExecutionCredential
}

type Store interface {
	HTTPSHosts
	PersonalStore
	ResolveGitHTTPSCheckout(context.Context, int64, []string) (Checkout, error)
}

// NormalizeCredential applies the shared manual Git credential form rules.
func NormalizeCredential(input domain.GitHTTPCredentialSecret) (domain.GitHTTPCredentialSecret, error) {
	endpoint, err := domain.ParseGitHTTPEndpoint(input.Host)
	if err != nil {
		return domain.GitHTTPCredentialSecret{}, err
	}
	name := strings.TrimSpace(input.Name)
	if name == "" || utf8.RuneCountInString(name) > 80 {
		return domain.GitHTTPCredentialSecret{}, errors.New("请输入 1 到 80 个字符的凭据名称")
	}
	host := endpoint.Scope()
	platform := domain.GitPlatformOther
	if host == "github.com" {
		platform = domain.GitPlatformGitHub
	}
	if endpoint.Scheme != "http" && strings.TrimSpace(input.Platform) != "" {
		var ok bool
		if platform, ok = domain.NormalizeGitPlatform(input.Platform); !ok {
			return domain.GitHTTPCredentialSecret{}, errors.New("平台只能是 github、gitlab 或 other")
		}
	}
	username := strings.TrimSpace(input.Username)
	if len(username) > 128 || strings.ContainsRune(username, ':') || strings.IndexFunc(username, unicode.IsControl) >= 0 {
		return domain.GitHTTPCredentialSecret{}, errors.New("用户名不超过 128 个字符，且不能包含冒号或控制字符")
	}
	token := strings.TrimSpace(input.Token)
	if len(token) > 4096 || strings.IndexFunc(token, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return domain.GitHTTPCredentialSecret{}, errors.New("访问令牌不超过 4096 个字符，且不能包含空白或控制字符")
	}
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{
		Name: name, Platform: platform, Host: host, Username: username,
	}, Token: token}, nil
}

func NormalizeHTTPSHost(entry HTTPSHost) (HTTPSHost, error) {
	host, err := domain.HTTPSHostScope(entry.Host)
	if err != nil {
		return HTTPSHost{}, err
	}
	platform, ok := domain.NormalizeGitPlatform(entry.Platform)
	if !ok {
		return HTTPSHost{}, errors.New("请选择 Git 托管平台")
	}
	addresses, err := ApprovedHTTPSAddresses(host, entry.Addresses)
	if err != nil {
		return HTTPSHost{}, err
	}
	return HTTPSHost{Host: host, Platform: platform, Addresses: addresses}, nil
}

func ApprovedHTTPSAddresses(host string, addresses []netip.Addr) ([]netip.Addr, error) {
	if len(addresses) == 0 {
		return nil, errors.New("请确认该 Git 主机允许连接的 IP 地址")
	}
	normalized := make([]netip.Addr, 0, len(addresses))
	for _, address := range addresses {
		ip := address.Unmap()
		if !ip.IsGlobalUnicast() || ip.Zone() != "" {
			return nil, errors.New("Git HTTPS 主机授权需要可路由的单播 IP 地址")
		}
		normalized = append(normalized, ip)
	}
	slices.SortFunc(normalized, netip.Addr.Compare)
	normalized = slices.Compact(normalized)
	if literal, err := netip.ParseAddr((&url.URL{Host: host}).Hostname()); err == nil &&
		(len(normalized) != 1 || normalized[0] != literal) {
		return nil, errors.New("IPv6 主机只能授权其自身地址")
	}
	return normalized, nil
}
