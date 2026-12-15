package httpapi

import (
	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
)

var (
	registerMu   sync.Mutex
	loginPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{1,63}$`)
)

// signupEnabled reports whether visitors may create accounts after the first
// administrator exists. Defaults to on; public deployments should disable it.
func signupEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("AGENTFLOW_ALLOW_SIGNUP"))) {
	case "0", "false", "no", "off":
		return false
	}
	return true
}

// Local browser enrollment belongs to password installations. An external
// identity deployment may never create a password account through this path.
// SSO counts only when both the app token and login URL are set, the same
// condition under which auth.Client.LoginURL leaves the password login page.
func (h *authHandlers) localSignupOptions() (needsSetup, allowed bool, err error) {
	policy, enabled := h.localSignupPolicy()
	if !enabled {
		return false, false, nil
	}
	accounts := h.accountStorage()
	if accounts == nil {
		return false, false, errors.New("account storage is unavailable")
	}
	if !policy.AllowBootstrap {
		return false, policy.AllowSignup, nil
	}
	needsSetup, err = accounts.NeedsLocalBootstrap()
	return needsSetup, needsSetup || policy.AllowSignup, err
}

func (h *authHandlers) localSignupPolicy() (accountstore.SignupPolicy, bool) {
	cfg := h.getAuthClient().Config()
	sso := strings.TrimSpace(cfg.AppToken) != "" && strings.TrimSpace(cfg.LoginURL) != ""
	if !h.fixedExecution && (trustGatewayIdentityHeaders() || sso) {
		return accountstore.SignupPolicy{}, false
	}
	return accountstore.SignupPolicy{AllowSignup: signupEnabled(),
		AllowBootstrap: len(repo.EnvPlatformAdmins()) == 0 && len(repo.BuiltinPlatformAdmins) == 0}, true
}

func (h *authHandlers) authSetup(c *gin.Context) {
	needsSetup, allowed, err := h.localSignupOptions()
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "无法读取注册状态"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"needsSetup": needsSetup, "signupEnabled": allowed})
}

const welcomeProjectID = "welcome"

// joinWelcomeProject makes the seeded demo project usable by new accounts so
// the onboarding path works before they create a project of their own.
func (h *authHandlers) joinWelcomeProject(userID int64) {
	if store, ok := h.projectAccess.(projectstore.TeamStore); ok {
		joinWelcomeProject(store, userID)
	} else if h.repo != nil {
		joinWelcomeProject(h.repo.ProjectsRepo, userID)
	}
}

func joinWelcomeProject(store projectstore.TeamStore, userID int64) {
	var err error
	for range 5 {
		project, ok := store.Project(welcomeProjectID)
		if !ok || project.HasMember(userID) {
			return
		}
		project.Members = append(project.Members, domain.ProjectMember{UserID: userID, Role: domain.ProjectRoleMember})
		err = store.PutProject(project)
		if err == nil {
			return
		}
		if app, conflict := apperr.As(err); !conflict || app.Kind != apperr.Conflict {
			break
		}
	}
	log.Printf("join welcome project: %v", err)
}

func (h *authHandlers) authRegister(c *gin.Context) {
	origin, err := url.Parse(c.GetHeader("Origin"))
	if err != nil || origin.Host != c.Request.Host || (origin.Scheme != "http" && origin.Scheme != "https") {
		c.JSON(http.StatusForbidden, gin.H{"error": "invalid request origin"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	var input struct {
		Login    string `json:"login"`
		Password string `json:"password"`
	}
	if c.ShouldBindJSON(&input) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid registration request"})
		return
	}
	input.Login = strings.TrimSpace(input.Login)
	if !loginPattern.MatchString(input.Login) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "用户名需 2–64 位，以字母或数字开头，只能包含字母、数字、_ . -"})
		return
	}
	if len(input.Password) < repo.MinPasswordLength || len(input.Password) > repo.MaxPasswordLength {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("密码需 %d–%d 个字符", repo.MinPasswordLength, repo.MaxPasswordLength)})
		return
	}
	// Only a valid request reaches the accounts, so only it spends the shared
	// password budget (see passwordLimiter).
	if !h.allowPasswordAttempt(c.RemoteIP()) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "Too many attempts. Try again in a minute."})
		return
	}
	policy, enabled := h.localSignupPolicy()
	if !enabled || !policy.AllowSignup && !policy.AllowBootstrap {
		c.JSON(http.StatusForbidden, gin.H{"error": "自助注册已关闭，请联系管理员创建账号"})
		return
	}
	if repo.IsAllowlistedPlatformAdmin(input.Login) {
		c.JSON(http.StatusForbidden, gin.H{"error": "该用户名是已配置的平台管理员，请由运维用账号命令创建，不能在浏览器中注册"})
		return
	}
	accounts := h.accountStorage()
	if accounts == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "无法读取注册状态"})
		return
	}
	u, first, err := accounts.RegisterLocalAccount(input.Login, input.Password, policy)
	if errors.Is(err, accountstore.ErrSignupClosed) {
		c.JSON(http.StatusForbidden, gin.H{"error": "自助注册已关闭，请联系管理员创建账号"})
		return
	}
	if errors.Is(err, accountstore.ErrLoginTaken) {
		c.JSON(http.StatusConflict, gin.H{"error": "该用户名已被使用"})
		return
	}
	if err != nil {
		respond(c, err)
		return
	}
	if !first {
		h.joinWelcomeProject(u.ID)
	}
	user := domainUserToAuth(u)
	token, err := h.getAuthClient().SignUser(user)
	if err != nil {
		respond(c, err)
		return
	}
	h.setAuthCookie(c.Writer, c.Request, token)
	c.JSON(http.StatusOK, gin.H{"user": h.annotateUser(user), "admin": first})
}
