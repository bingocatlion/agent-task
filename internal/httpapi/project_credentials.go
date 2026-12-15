package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/repo"
	"github.com/gin-gonic/gin"
)

type projectCredentialsHandlers struct {
	*deps
}

func (d deps) projectCredentialAccess(req *http.Request, projectID string, userID int64) (use, manage bool) {
	project, ok := d.executionProject(projectID)
	if !ok || project.ID != projectID {
		return false, false
	}
	return domain.ProjectCredentialAccess(project, userID, d.isPlatformAdmin(req))
}

func (h *projectCredentialsHandlers) authorize(c *gin.Context, manage bool) (string, bool, bool) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录后访问项目凭据"})
		return "", false, false
	}
	id := strings.TrimSpace(c.Param("id"))
	use, canManage := h.projectCredentialAccess(c.Request, id, user.ID)
	if !use || (manage && !canManage) {
		c.JSON(http.StatusForbidden, gin.H{"error": "无权访问或管理该项目的凭据"})
		return "", false, false
	}
	c.Header("Cache-Control", "no-store")
	return id, canManage, true
}

func (h *projectCredentialsHandlers) list(c *gin.Context) {
	projectID, canManage, ok := h.authorize(c, false)
	if !ok {
		return
	}
	store := h.projectCredentialStorage()
	var items []domain.ProjectCredential
	var err error
	if scoped, ok := store.(projectcredentialstore.ActorStore); ok {
		items, err = scoped.ProjectCredentialsForActor(c.Request.Context(), projectID, h.credentialActor(c.Request))
	} else {
		items, err = store.ProjectCredentials(c.Request.Context(), projectID)
	}
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, projectcredentialstore.ErrForbidden) || errors.Is(err, projectcredentialstore.ErrUnavailable) {
			status = http.StatusForbidden
		}
		c.JSON(status, gin.H{"error": "读取项目凭据失败"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"credentials": items, "canManage": canManage})
}

func (h *projectCredentialsHandlers) save(c *gin.Context) {
	projectID, _, ok := h.authorize(c, true)
	if !ok {
		return
	}
	var input domain.ProjectCredentialInput
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 512*1024)
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "项目凭据格式无效或超过大小限制"})
		return
	}
	id := c.Param("credentialId")
	create := c.Request.Method == http.MethodPost
	if create {
		id = randomID()
	}
	store := h.projectCredentialStorage()
	var credential domain.ProjectCredential
	var err error
	if scoped, ok := store.(projectcredentialstore.ActorStore); ok {
		credential, err = scoped.SaveProjectCredentialForActor(c.Request.Context(), projectID, id, create, input, h.credentialActor(c.Request))
	} else {
		credential, err = store.SaveProjectCredential(c.Request.Context(), projectID, id, create, input)
	}
	if err != nil {
		status := http.StatusBadRequest
		app, hasKind := apperr.As(err)
		switch {
		case errors.Is(err, projectcredentialstore.ErrKey):
			status = http.StatusServiceUnavailable
		case errors.Is(err, projectcredentialstore.ErrUnavailable):
			status = http.StatusNotFound
		case errors.Is(err, projectcredentialstore.ErrName), hasKind && app.Kind == apperr.Conflict:
			status = http.StatusConflict
		case errors.Is(err, projectcredentialstore.ErrForbidden):
			status = http.StatusForbidden
		}
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	status := http.StatusOK
	if create {
		status = http.StatusCreated
	}
	c.JSON(status, credential)
}

func (h *projectCredentialsHandlers) delete(c *gin.Context) {
	projectID, _, ok := h.authorize(c, true)
	if !ok {
		return
	}
	store, id := h.projectCredentialStorage(), c.Param("credentialId")
	var err error
	if scoped, ok := store.(projectcredentialstore.ActorStore); ok {
		err = scoped.DeleteProjectCredentialForActor(c.Request.Context(), projectID, id, h.credentialActor(c.Request))
	} else {
		err = store.DeleteProjectCredential(c.Request.Context(), projectID, id)
	}
	if err != nil {
		if errors.Is(err, projectcredentialstore.ErrUnavailable) {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}
		if errors.Is(err, projectcredentialstore.ErrForbidden) {
			c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
			return
		}
		if app, ok := apperr.As(err); ok && app.Kind == apperr.Conflict {
			c.JSON(http.StatusConflict, gin.H{"error": app.Message})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "删除项目凭据失败"})
		return
	}
	c.Status(http.StatusNoContent)
}

func (d deps) credentialActor(r *http.Request) projectcredentialstore.Actor {
	user, ok := d.requestUser(r, true)
	if !ok || user == nil {
		return projectcredentialstore.Actor{}
	}
	return projectcredentialstore.Actor{UserID: user.ID, PlatformAdmin: d.isPlatformAdmin(r), AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
}

func (d deps) authorizedCredentialNames(r *http.Request, projectID string, ids []string, userID int64) ([]string, error) {
	store := d.projectCredentialStorage()
	if scoped, ok := store.(projectcredentialstore.ActorStore); ok {
		actor := d.credentialActor(r)
		if actor.UserID != userID {
			return nil, projectcredentialstore.ErrForbidden
		}
		return scoped.ProjectCredentialVariableNamesForActor(r.Context(), projectID, ids, actor)
	}
	return store.ProjectCredentialVariableNames(r.Context(), projectID, ids)
}

func (d deps) availableCredentialMetadata(r *http.Request, projectID string, ids []string, userID int64) ([]domain.ProjectCredential, error) {
	store := d.projectCredentialStorage()
	if scoped, ok := store.(projectcredentialstore.ActorStore); ok {
		actor := d.credentialActor(r)
		if actor.UserID != userID {
			return nil, projectcredentialstore.ErrForbidden
		}
		return scoped.AvailableProjectCredentialMetadataForActor(r.Context(), projectID, ids, actor)
	}
	return store.AvailableProjectCredentialMetadata(r.Context(), projectID, ids)
}
