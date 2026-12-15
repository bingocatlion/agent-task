package httpapi

import (
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gin-gonic/gin"
)

type issueDeletionView struct {
	domain.Issue
	DeletionAllowed       bool                      `json:"deletionAllowed"`
	DeletionPending       bool                      `json:"deletionPending,omitempty"`
	DeletionRequiresForce bool                      `json:"deletionRequiresForce,omitempty"`
	DeletionBlock         *issuestore.DeletionBlock `json:"deletionBlock,omitempty"`
	ClosureAllowed        bool                      `json:"closureAllowed"`
	ReopenAllowed         bool                      `json:"reopenAllowed,omitempty"`
}

func (h issuesHandlers) issueDeletionViews(issues []domain.Issue) ([]issueDeletionView, error) {
	if issues == nil {
		return nil, nil
	}
	lifecycle, supported := h.issueLifecycleStorage()
	var states map[string]issuestore.DeletionState
	if supported {
		var err error
		states, err = lifecycle.IssueDeletionStates(issues)
		if err != nil {
			return nil, err
		}
	}
	out := make([]issueDeletionView, 0, len(issues))
	for _, issue := range issues {
		state := states[issue.ID]
		if !supported {
			state.Block = &issuestore.DeletionBlock{Code: "lifecycle_unavailable", Reason: issueLifecycleUnavailable().Message}
		}
		out = append(out, issueDeletionView{
			Issue:                 issue,
			DeletionAllowed:       state.Block == nil,
			DeletionRequiresForce: state.RequiresForce(),
			DeletionBlock:         state.Block,
			ClosureAllowed:        state.Block == nil,
		})
	}
	return out, nil
}

func (h issuesHandlers) issueView(c *gin.Context, issue domain.Issue) (issueDeletionView, error) {
	views, err := h.issueDeletionViews([]domain.Issue{issue})
	if err != nil {
		return issueDeletionView{}, err
	}
	view := views[0]
	if closure := h.fixedIssueClosure(); closure != nil {
		state, err := closure.IssueClosureState(c.Request.Context(), issue)
		if err != nil {
			return issueDeletionView{}, err
		}
		view.ClosureAllowed, view.ReopenAllowed = state.CanClose, state.CanReopen
	}
	if deletion := h.fixedIssueDeletion(); deletion != nil {
		state, pending, err := deletion.IssueDeletionState(c.Request.Context(), issue)
		if err != nil {
			return issueDeletionView{}, err
		}
		view.DeletionAllowed = state.Block == nil && (pending || view.ClosureAllowed || strings.EqualFold(issue.Status, "closed"))
		view.DeletionPending = pending
		view.DeletionRequiresForce, view.DeletionBlock = state.RequiresForce(), state.Block
		if pending {
			view.ClosureAllowed, view.ReopenAllowed = false, false
		}
	}
	return view, nil
}

func (h issuesHandlers) writeIssueView(c *gin.Context, status int, issue domain.Issue) {
	view, err := h.issueView(c, issue)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(status, view)
}
