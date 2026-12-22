package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/tokenstore"

	"github.com/gin-gonic/gin"
)

type requestUserContextKey struct{}

func authRequired() bool {
	value := strings.TrimSpace(os.Getenv("AGENTFLOW_AUTH_REQUIRED"))
	if value == "" {
		return false
	}
	required, err := strconv.ParseBool(value)
	return err == nil && required
}

func (d deps) authRequired() bool { return d.fixedExecution || authRequired() }

type tokenHandlers struct {
	*deps
}

func (d deps) apiTokenStorage() tokenstore.Store {
	if d.tokenStore != nil {
		return d.tokenStore
	}
	if d.repo != nil {
		return d.repo.TokensRepo
	}
	return nil
}

func (d deps) accountStorage() accountstore.Store {
	if d.accountStore != nil {
		return d.accountStore
	}
	if d.repo != nil {
		return d.repo.UsersRepo
	}
	return nil
}

func (d deps) identity(id int64) (domain.User, bool) {
	if accounts := d.accountStorage(); accounts != nil {
		user, found, err := accounts.Identity(id)
		return user, found && err == nil
	}
	return domain.User{}, false
}

// userAccessAuth protects public API and MCP calls when explicitly enabled.
// Studio assets and the login exchange remain public so a guest can reach the
// sign-in flow. Token-management handlers always enforce interactive login.
func (h *tokenHandlers) userAccessAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method == http.MethodOptions {
			c.Next()
			return
		}
		// Always attach the signed-in actor when present. LocalInvoker and
		// background generation hops reuse this request context; without the
		// key, login-gated tools (runs_cancel, etc.) see an anonymous
		// call and return 请先登录 even though the outer /mcp or generation
		// request was authenticated via cookie.
		if service := h.desktopDispatch; service != nil {
			if raw, present := bearerToken(c.Request); present && constantTimeEqual(raw, service.Token) {
				user, ok := h.desktopDispatchUser(c)
				if !ok {
					c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "desktop dispatch credential is outside its grant"})
					return
				}
				c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), requestUserContextKey{}, user))
				c.Next()
				return
			}
		}
		user, credentialErr := h.resolveRequestUser(c.Request, true)
		if h.authRequired() && protectedAccessPath(c.Request.URL.Path) && user == nil {
			if credentialErr != nil {
				respondCredentialLookupUnavailable(c)
				return
			}
			c.Header("WWW-Authenticate", `Bearer realm="AgentFlow"`)
			c.JSON(http.StatusUnauthorized, map[string]string{"error": "authentication required"})
			c.Abort()
			return
		}
		if user != nil {
			c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), requestUserContextKey{}, user))
		}
		c.Next()
	}
}

func requireExecutionReady(ready func() bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !ready() {
			respondCredentialLookupUnavailable(c)
		}
	}
}

func respondCredentialLookupUnavailable(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication service unavailable", "code": "credential_lookup_unavailable"})
}

func isKnowledgeOAuthCallbackPath(path string) bool {
	if path == "/api/knowledge/oauth/callback" {
		return true
	}
	rest, ok := strings.CutPrefix(path, "/api/knowledge/oauth/")
	if !ok {
		return false
	}
	typ, ok := strings.CutSuffix(rest, "/callback")
	if !ok || typ == "" {
		return false
	}
	return !strings.Contains(typ, "/")
}

func protectedAccessPath(path string) bool {
	// Ingestion always checks its own project-scoped credential.
	if path == insightIngestPath {
		return false
	}
	// OAuth callbacks arrive in a fresh tab without a platform session; the
	// signed state parameter is the credential.
	if isKnowledgeOAuthCallbackPath(path) {
		return false
	}
	if path == "/mcp" {
		return true
	}
	if !strings.HasPrefix(path, "/api/") {
		return false
	}
	// Runner-agent endpoints carry their own bootstrap/session credentials.
	if isRunnerAgentPath(path) {
		return false
	}
	switch path {
	// gongfeng/start checks the session itself so a signed-out browser
	// gets a page that says so, not a bare JSON 401.
	case "/api/health", "/api/auth/password", "/api/auth/setup", "/api/auth/register", "/api/auth/current", "/api/auth/exchange", "/api/auth/logout", "/api/auth/local", "/api/auth/photo", "/api/auth/gongfeng/start", "/api/auth/gongfeng/callback":
		return false
	default:
		if strings.HasPrefix(path, "/api/auth/photo/") {
			return false
		}
		return path != "/api/auth/tokens" && !strings.HasPrefix(path, "/api/auth/tokens/")
	}
}

// requestUser 挂 deps（token 鉴权与多个领域共用）。It resolves a signed
// browser session or a user API token. Gateway identity headers are resolved
// by authCurrent, which exchanges them for the signed HttpOnly browser cookie.
func (d deps) requestUser(r *http.Request, allowBearer bool) (*auth.User, bool) {
	user, err := d.resolveRequestUser(r, allowBearer)
	return user, user != nil && err == nil
}

func (d deps) resolveRequestUser(r *http.Request, allowBearer bool) (*auth.User, error) {
	if current, ok := r.Context().Value(requestUserContextKey{}).(*auth.User); ok && current != nil && !current.IsGuest {
		return current, nil
	}
	return d.resolveRequestCredential(r, allowBearer, true)
}

func (d deps) readRequestCredential(r *http.Request, allowBearer bool) (*auth.User, bool) {
	user, err := d.resolveRequestCredential(r, allowBearer, true)
	return user, user != nil && err == nil
}

// Reject malformed Bearer credentials before a dependency outage can
// obscure the syntax error. Legacy credentials need no product prefix.
var bearerCredentialSyntax = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

func (d deps) resolveRequestCredential(r *http.Request, allowBearer, allowPreviewLogin bool) (*auth.User, error) {
	if allowBearer {
		if raw, ok := bearerToken(r); ok {
			if !bearerCredentialSyntax.MatchString(raw) {
				return nil, nil
			}
			tokens := d.apiTokenStorage()
			if tokens == nil {
				return nil, nil
			}
			sum := sha256.Sum256([]byte(raw))
			hash, now := hex.EncodeToString(sum[:]), time.Now().UTC()
			var token domain.APIToken
			var valid bool
			var err error
			if lookup, ok := tokens.(tokenstore.ActiveTokenLookup); ok {
				token, valid, err = lookup.LookupActiveAPITokenByHash(r.Context(), hash, now)
			} else {
				token, valid = tokens.ActiveAPITokenByHash(hash, now)
			}
			accounts := d.accountStorage()
			if err != nil || !valid || accounts == nil {
				return nil, err
			}
			stored, found, err := accounts.Identity(token.UserID)
			if err != nil || !found {
				return nil, err
			}
			return domainUserToAuth(stored), nil
		}
	}
	cookie, err := r.Cookie(authCookieName)
	if err != nil || cookie.Value == "" {
		if allowPreviewLogin {
			user, _ := d.previewLocalAuthUser()
			return user, nil
		}
		return nil, nil
	}
	user, err := d.getAuthClient().ParseSignedUser(cookie.Value)
	if err != nil || user == nil || user.IsGuest || strings.TrimSpace(user.LoginName) == "" || authSessionExpired(user) {
		if allowPreviewLogin {
			local, _ := d.previewLocalAuthUser()
			return local, nil
		}
		return nil, nil
	}
	accounts := d.accountStorage()
	if accounts == nil {
		return nil, nil
	}
	stored, exists, err := accounts.IdentityByLogin(user.LoginName)
	if err != nil || user.ID > 0 && (!exists || user.ID != stored.ID) || d.fixedExecution && (!exists || user.ID <= 0) {
		return nil, err
	}
	// Legacy signed cookies may predate a stored account. Their claims can
	// still reach onboarding, but a stale cookie role is never authoritative.
	user.IsPlatformAdmin = repo.IsAllowlistedPlatformAdmin(user.LoginName)
	if exists {
		current := domainUserToAuth(stored)
		current.AuthTime, current.AvatarURL = user.AuthTime, user.AvatarURL
		return current, nil
	}
	return user, nil
}

func bearerToken(r *http.Request) (string, bool) {
	value := strings.TrimSpace(r.Header.Get("Authorization"))
	scheme, raw, ok := strings.Cut(value, " ")
	raw = strings.TrimSpace(raw)
	return raw, ok && strings.EqualFold(scheme, "Bearer") && raw != ""
}

// previewLocalAuthUser signs the configured local acceptance user into this
// process only. It stays off unless the preview start script sets
// AGENTFLOW_PREVIEW_LOCAL_LOGIN=1, authentication is not required, and
// AGENTFLOW_LOCAL_LOGIN_USER names an existing user.
func (d deps) previewLocalAuthUser() (*auth.User, bool) {
	accounts := d.accountStorage()
	if strings.TrimSpace(os.Getenv("AGENTFLOW_PREVIEW_LOCAL_LOGIN")) != "1" || d.authRequired() || accounts == nil {
		return nil, false
	}
	login := strings.TrimSpace(os.Getenv("AGENTFLOW_LOCAL_LOGIN_USER"))
	if login == "" {
		return nil, false
	}
	stored, ok, err := accounts.IdentityByLogin(login)
	if err != nil || !ok {
		return nil, false
	}
	user := domainUserToAuth(stored)
	user.AvatarURL = auth.AvatarURL(stored.LoginName, 100)
	return user, true
}

func domainUserToAuth(user domain.User) *auth.User {
	return &auth.User{
		ID:              user.ID,
		StaffID:         user.StaffID,
		LoginName:       user.LoginName,
		ChineseName:     user.ChineseName,
		DeptID:          user.DeptID,
		DeptName:        user.DeptName,
		IsGuest:         false,
		IsPlatformAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName) || domain.IsPlatformAdmin(user),
		AuthTime:        time.Now().UTC(),
	}
}

// annotateUser fills IsPlatformAdmin from the store / builtin allowlist.
// The flag is computed on every response so a cookie never becomes the source of truth.
func (d deps) annotateUser(user *auth.User) *auth.User {
	if user == nil || user.IsGuest {
		return user
	}
	user.IsPlatformAdmin = d.currentPlatformAdmin(user.LoginName, user.ID)
	return user
}

func (d deps) isPlatformAdmin(r *http.Request) bool {
	user, ok := d.requestUser(r, true)
	if !ok || user == nil {
		return false
	}
	return d.currentPlatformAdmin(user.LoginName, user.ID)
}

func (d deps) currentPlatformAdmin(login string, userID int64) bool {
	if repo.IsAllowlistedPlatformAdmin(login) {
		return true
	}
	accounts := d.accountStorage()
	if accounts == nil {
		return false
	}
	stored, found, err := accounts.IdentityByLogin(login)
	return err == nil && found && (userID <= 0 || userID == stored.ID) && domain.IsPlatformAdmin(stored)
}

// 路由: g.GET("/api/auth/tokens", h.authTokens)
//
//	g.POST("/api/auth/tokens", h.authTokens)
func (h *tokenHandlers) authTokens(c *gin.Context) {
	user, ok := h.interactiveTokenOwner(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理个人 Token"})
		return
	}
	tokens, accounts := h.apiTokenStorage(), h.accountStorage()
	if tokens == nil || accounts == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "账号存储不可用"})
		return
	}
	if user.ID <= 0 {
		stored, err := accounts.RefreshIdentity(user.ToDomain())
		if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"error": "保存登录用户失败"})
			return
		}
		user.ID = stored.ID
	}

	c.Header("Cache-Control", "no-store")
	switch c.Request.Method {
	case http.MethodGet:
		c.JSON(http.StatusOK, tokens.APITokens(user.ID))
	case http.MethodPost:
		var input struct {
			Name          string `json:"name"`
			ExpiresInDays int    `json:"expiresInDays"`
		}
		if !decode(c, &input) {
			return
		}
		name := strings.TrimSpace(input.Name)
		if name == "" {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "Token 名称不能为空"})
			return
		}
		if len([]rune(name)) > 128 {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "Token 名称不能超过 128 个字符"})
			return
		}
		days := input.ExpiresInDays
		if days == 0 {
			days = 90
		}
		if days < 1 || days > 365 {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "有效期必须在 1 到 365 天之间"})
			return
		}
		plain, err := newAPIToken()
		if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"error": "生成 Token 失败"})
			return
		}
		now := time.Now().UTC()
		expires := now.Add(time.Duration(days) * 24 * time.Hour)
		sum := sha256.Sum256([]byte(plain))
		token := domain.APIToken{
			ID:        "tok-" + randomID(),
			UserID:    user.ID,
			Name:      name,
			Prefix:    tokenPrefix(plain),
			TokenHash: hex.EncodeToString(sum[:]),
			ExpiresAt: &expires,
			CreatedAt: now,
		}
		if err := tokens.PutAPIToken(token); err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"error": "保存 Token 失败"})
			return
		}
		c.JSON(http.StatusCreated, map[string]any{"token": plain, "metadata": token})
	}
}

// 路由: g.DELETE("/api/auth/tokens/:id", h.authToken)
func (h *tokenHandlers) authToken(c *gin.Context) {
	user, ok := h.interactiveTokenOwner(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理个人 Token"})
		return
	}
	id := strings.TrimSpace(c.Param("id"))
	if id == "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "Token ID 不能为空"})
		return
	}
	tokens := h.apiTokenStorage()
	if tokens == nil || !tokens.RevokeAPIToken(id, user.ID, time.Now().UTC()) {
		c.JSON(http.StatusNotFound, map[string]string{"error": "Token 不存在或已撤销"})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// interactiveTokenOwner resolves the browser-session user for token
// management. userAccessAuth already attaches Bearer callers to the request
// context, so requestUser(…, false) alone would still accept an API token and
// let a leaked token mint replacements that outlive its revocation.
func (h *tokenHandlers) interactiveTokenOwner(c *gin.Context) (*auth.User, bool) {
	if _, bearer := bearerToken(c.Request); bearer {
		return nil, false
	}
	return h.requestUser(c.Request, false)
}

func newAPIToken() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return "afp_" + base64.RawURLEncoding.EncodeToString(raw), nil
}

func randomID() string {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func tokenPrefix(token string) string {
	if len(token) <= 12 {
		return token
	}
	return token[:12]
}
