// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

const runActionInboxCursorPurpose = "agentflow/execution-action-inbox/v2"

func runInboxCursorCipher(secret string) (cipher.AEAD, error) {
	if strings.TrimSpace(secret) == "" {
		return nil, errors.New("execution action inbox requires a configured session signing secret")
	}
	key := hmac.New(sha256.New, []byte(secret))
	_, _ = key.Write([]byte(runActionInboxCursorPurpose))
	block, err := aes.NewCipher(key.Sum(nil))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func decodeRunInboxCursor(aead cipher.AEAD, raw string, scope []byte) (scylladb.RunActionInboxSeek, bool) {
	var seek scylladb.RunActionInboxSeek
	ok := decodeRunInboxSeek(aead, raw, scope, &seek)
	return seek, ok && (raw == "" || scylladb.ValidateRunActionInboxSeek(seek) == nil)
}

func decodeRunInboxSeek(aead cipher.AEAD, raw string, scope []byte, seek any) bool {
	if raw == "" {
		return true
	}
	if len(raw) > 2048 {
		return false
	}
	sealed, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return false
	}
	data, err := aead.Open(nil, nil, sealed, scope)
	return err == nil && json.Unmarshal(data, seek) == nil
}

func (h *runsHandlers) runActionInbox(aead cipher.AEAD) gin.HandlerFunc {
	return func(c *gin.Context) {
		h.serveRunActionInbox(c, aead)
	}
}

func (h *runsHandlers) serveRunActionInbox(c *gin.Context, aead cipher.AEAD) {
	c.Header("Cache-Control", "private, no-store")
	projectID := strings.TrimSpace(c.Query("projectId"))
	kind := c.Query("kind")
	if projectID == "" || kind != "" && kind != scylladb.RunActionInboxApproval && kind != scylladb.RunActionInboxFailure {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid execution inbox project or kind"})
		return
	}
	if h.executionProjectID != "" && projectID != h.executionProjectID {
		c.JSON(http.StatusForbidden, gin.H{"error": "request is outside the authorized execution project"})
		return
	}
	limit := scylladb.RunActionInboxPageSize
	if raw := c.Query("limit"); raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > scylladb.RunActionInboxPageSize {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid execution inbox limit"})
			return
		}
	}
	user, err := h.resolveRequestUser(c.Request, true)
	if err != nil {
		runInboxUnavailable(c)
		return
	}
	if user == nil || user.ID <= 0 || user.IsGuest {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	if !h.requireRunProjectAccess(c, projectID, false) {
		return
	}
	commands, native := h.native.(*scyllaFixedRunCommands)
	var relational *repo.RunsRepo
	if !native {
		relational, _ = h.runHTTPStorage().(*repo.RunsRepo)
	}
	postgres := relational != nil && relational.PostgresActionInboxAvailable()
	if !native && (relational == nil || (!postgres && !relational.SQLiteActionInboxAvailable()) || h.executionProjectID != "") {
		c.JSON(http.StatusServiceUnavailable, gin.H{"code": "execution_inbox_backend_unavailable", "error": "execution action inbox is unavailable for this storage"})
		return
	}
	if aead == nil {
		runInboxUnavailable(c)
		return
	}
	scopeFields := []string{projectID, kind, strconv.FormatInt(user.ID, 10)}
	switch {
	case postgres:
		scopeFields = append(scopeFields, "postgres-v7")
	case !native:
		scopeFields = append(scopeFields, "sqlite-v3")
	}
	scope, _ := json.Marshal(scopeFields)
	canWrite, _ := h.runProjectAllowed(c.Request, projectID, true)
	var items []runstore.RunActionInboxItem
	var nextSeek any
	if native {
		seek, valid := decodeRunInboxCursor(aead, c.Query("cursor"), scope)
		if !valid {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid execution inbox cursor"})
			return
		}
		var actor *scylladb.FixedNativeApprovalActor
		if canWrite {
			actor = &scylladb.FixedNativeApprovalActor{
				UserID: user.ID, Login: user.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName),
			}
		}
		page, err := commands.runs.ReadRunActionInboxPage(c.Request.Context(), projectID, kind, seek, limit, actor, func(run domain.Run) bool {
			return blockedRunIssueReason(h.deps, run) == ""
		})
		if err != nil {
			runInboxUnavailable(c)
			return
		}
		items = page.Items
		if page.Next != nil {
			nextSeek = page.Next
		}
	} else {
		var seek repo.SQLiteActionInboxSeek
		if !decodeRunInboxSeek(aead, c.Query("cursor"), scope, &seek) || !seek.Valid() {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid execution inbox cursor"})
			return
		}
		var page repo.SQLiteActionInboxPage
		var err error
		if postgres {
			page, err = relational.ReadPostgresActionInboxPageFor(c.Request.Context(), projectID, kind, seek, limit, canWrite && h.engine != nil, user.ToDomain())
		} else {
			page, err = relational.ReadSQLiteActionInboxPageFor(c.Request.Context(), projectID, kind, seek, limit, canWrite && h.engine != nil, user.ToDomain())
		}
		if err != nil {
			runInboxUnavailable(c)
			return
		}
		items = page.Items
		if len(items) > 0 {
			ids := make([]string, 0, len(items))
			for _, item := range items {
				ids = append(ids, item.RunID)
			}
			// Issue scope can move between the bounded read and response.
			// Reuse the same live authorization projection as Run detail.
			access, err := h.runAccessStore().RunAccesses(ids)
			if err != nil {
				runInboxUnavailable(c)
				return
			}
			items = slices.DeleteFunc(items, func(item runstore.RunActionInboxItem) bool {
				scope, found := access[item.RunID]
				return !found || scope.PersonalWorkspace || scope.ProjectID != projectID
			})
		}
		if page.Next != nil {
			nextSeek = page.Next
		}
	}
	if !h.requireRunProjectAccess(c, projectID, false) {
		return
	}
	if stillCanWrite, _ := h.runProjectAllowed(c.Request, projectID, true); stillCanWrite != canWrite {
		c.JSON(http.StatusConflict, gin.H{"error": "execution inbox permissions changed"})
		return
	}
	next := ""
	if nextSeek != nil {
		data, _ := json.Marshal(nextSeek)
		next = base64.RawURLEncoding.EncodeToString(aead.Seal(nil, nil, data, scope))
	}
	c.JSON(http.StatusOK, gin.H{
		"items": items, "nextCursor": next, "pageCount": len(items),
		"countStatus": "unavailable", "total": nil, "counts": nil,
	})
}

func runInboxUnavailable(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "execution action inbox is unavailable"})
}
