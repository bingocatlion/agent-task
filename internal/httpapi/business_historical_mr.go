// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

type HistoricalMRReportReader interface {
	HistoricalMRReport(context.Context, string, domain.AnalyticsFilter, projectstore.BusinessReportActor) (domain.BusinessHistoricalMRReport, error)
}

type historicalMRReportHandlers struct {
	*deps
	reader HistoricalMRReportReader
}

// NewHistoricalMRReportHandler serves the independently authorized read
// projection with the existing execution session and no login/write routes.
func NewHistoricalMRReportHandler(accounts accountstore.Store, reader HistoricalMRReportReader, sessionSecret string) (http.Handler, error) {
	if accounts == nil || reader == nil || strings.TrimSpace(sessionSecret) == "" {
		return nil, errors.New("historical MR HTTP requires its reader, account store, and configured session secret")
	}
	h := &historicalMRReportHandlers{deps: &deps{
		fixedExecution: true, accountStore: accounts, authClient: auth.NewClient(auth.Config{SessionSecret: sessionSecret}),
	}, reader: reader}
	router := gin.New()
	router.HandleMethodNotAllowed = true
	router.GET("/api/business-domain-report/historical-mr", h.report)
	return router, nil
}

func (h *historicalMRReportHandlers) report(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	user, err := h.resolveRequestCredential(c.Request, false, false)
	if err != nil {
		writeCredentialLookupUnavailable(c)
		return
	}
	if user == nil || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}
	query, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil || !validHistoricalMRQuery(query) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "查询须指定一个 projectId，支持 from、to、grain 和 timeZone"})
		return
	}
	filter, err := businessReportFilter(query)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	actor := projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName,
		AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(user.LoginName)}
	report, err := h.reader.HistoricalMRReport(c.Request.Context(), query.Get("projectId"), filter, actor)
	if err != nil {
		if _, ok := apperr.As(err); !ok {
			err = apperr.New(apperr.Unavailable, "历史 MR 报表数据不可用").With("code", "business_report_history_unavailable")
		}
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, report)
}

func validHistoricalMRQuery(query url.Values) bool {
	projectID := query.Get("projectId")
	if projectID == "" || strings.TrimSpace(projectID) != projectID || !utf8.ValidString(projectID) || utf8.RuneCountInString(projectID) > 128 {
		return false
	}
	for key, values := range query {
		switch key {
		case "projectId", "from", "to", "grain", "timeZone":
			if len(values) != 1 {
				return false
			}
		default:
			return false
		}
	}
	return true
}
