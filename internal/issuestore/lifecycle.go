// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

// PrepareIssueForSave applies issue lifecycle rules independently of storage.
// Each repository handles number allocation, ownership, and catalog lookup.
func PrepareIssueForSave(v domain.Issue, old domain.Issue, ok, fromSync bool, now time.Time) (domain.Issue, error) {
	preserveStatus := fromSync && ok
	if ok {
		if preserveStatus {
			if old.ProjectID != "" && v.ProjectID != "" && old.ProjectID != v.ProjectID {
				return v, apperr.New(apperr.Conflict, "已有工单归属其他项目")
			}
			if v.ProjectID == "" {
				v.ProjectID = old.ProjectID
			}
			v.Status = old.Status
			v.CloseSource = old.CloseSource
			v.AutomationState = old.AutomationState
			v.Clarification = old.Clarification
		}
		v.CreatedAt = old.CreatedAt
		if v.Number == 0 {
			v.Number = old.Number
		}
		if strings.TrimSpace(v.AutomationState) == "" {
			v.AutomationState = old.AutomationState
			// sopMode=sop lifts the no-LOOP choice, and with it the "ignored"
			// that choice set, as binding or running a LOOP from the page does.
			if old.WithoutSOP() && strings.EqualFold(strings.TrimSpace(v.SOPMode), domain.IssueSOPUse) && v.AutomationState == "ignored" {
				v.AutomationState = "eligible"
			}
		}
		if len(v.Operations) == 0 && len(old.Operations) > 0 {
			v.Operations = old.Operations
		}
		if strings.TrimSpace(v.ConversationSessionID) == "" {
			v.ConversationSessionID = old.ConversationSessionID
		}
		if strings.TrimSpace(v.SOPMode) == "" {
			v.SOPMode = old.SOPMode
		}
		if !old.Clarification.StartedAt.IsZero() && (v.Clarification.StartedAt.IsZero() || v.Clarification.StartedAt.After(old.Clarification.StartedAt)) {
			v.Clarification.StartedAt = old.Clarification.StartedAt
		}
		if v.ProjectID != old.ProjectID {
			v.Clarification.SessionID = ""
			v.Clarification.SessionUserID = 0
			if v.Clarification.Status == domain.ClarificationAnalyzing {
				v.Clarification.Status = domain.ClarificationNeedsUser
				if len(v.Clarification.Questions) > 0 {
					v.Clarification.Status = domain.ClarificationInProgress
				}
			}
		}
		preserveIssueDeliveryFields(&v, old)
	} else {
		v.CreatedAt = now
	}
	if !preserveStatus {
		if v.TrackerClosed() && v.Status != "closed" {
			v.Status = "closed"
			v.CloseSource = "external"
		}
		if v.Status == "closed" {
			if v.CloseSource == "" {
				if ok && old.Status == "closed" {
					v.CloseSource = old.CloseSource
					if v.CloseSource == "" {
						v.CloseSource = "manual" // pre-CloseSource manual close
					}
				} else if v.TrackerClosed() {
					v.CloseSource = "external"
				} else {
					v.CloseSource = "manual"
				}
			}
		} else {
			v.CloseSource = ""
		}
		if v.Status == "done" || v.Status == "closed" || v.Status == "cancelled" || v.GongfengClosed() {
			v.AutomationState = "ignored"
		}
	}
	// Completion is a lifecycle event, not an editable client timestamp. Keep
	// legacy unknown times unknown on ordinary edits, and clear on reopening.
	v.CompletedAt = time.Time{}
	if ok && v.Completed() {
		if old.Completed() {
			v.CompletedAt = old.CompletedAt
		} else {
			v.CompletedAt = now
		}
	}
	if v.WithoutSOP() {
		v.SOPMode = domain.IssueSOPNone
		v.WorkflowID, v.PlaybookID, v.SOPBindings = "", "", nil
		v.AutomationState = "ignored"
	} else {
		v.SOPMode = ""
	}
	v.UpdatedAt = now
	return v, nil
}

// preserveIssueDeliveryFields keeps delivery lock metadata when Gongfeng/TAPD sync
// writes an issue snapshot that omitted those fields (race with MR reconcile).
func preserveIssueDeliveryFields(v *domain.Issue, old domain.Issue) {
	if strings.TrimSpace(old.DeliveryState) == "" {
		return
	}
	if strings.TrimSpace(v.DeliveryState) == "" {
		v.DeliveryState = old.DeliveryState
	}
	if strings.TrimSpace(v.DeliveryMRURL) == "" {
		v.DeliveryMRURL = old.DeliveryMRURL
	}
	if strings.TrimSpace(v.DeliveryMRState) == "" {
		v.DeliveryMRState = old.DeliveryMRState
	}
	if len(v.DeliveryMRs) == 0 && domain.SameGongfengMR(v.DeliveryMRURL, old.DeliveryMRURL) {
		v.DeliveryMRs = old.DeliveryMRs
	}
	if v.DeliveryUpdatedAt.IsZero() {
		v.DeliveryUpdatedAt = old.DeliveryUpdatedAt
	}
}
