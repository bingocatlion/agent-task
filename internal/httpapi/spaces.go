package httpapi

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/spacestore"
	"agentflow/internal/spacetimelinestore"

	"github.com/gin-gonic/gin"
)

// spacesHandlers serves workbench conversations. A conversation is a chat
// room that may carry one platform requirement (issue); access, dispatch and
// approvals reuse the room handlers so both surfaces stay consistent.
type spacesHandlers struct {
	*deps
	rooms *roomsHandlers
}

type spaceMemberView struct {
	domain.SpaceMember
	ProjectRole string `json:"projectRole,omitempty"`
}

// spaceRequirement summarises the issue a conversation carries.
type spaceRequirement struct {
	ID       string    `json:"id"`
	Number   int       `json:"number"`
	Title    string    `json:"title"`
	Status   string    `json:"status"`
	Priority string    `json:"priority"`
	Updated  time.Time `json:"updatedAt"`
}

type spaceView struct {
	domain.RequirementSpace
	Title            string                             `json:"title"`
	Requirement      *spaceRequirement                  `json:"requirement,omitempty"`
	ProjectName      string                             `json:"projectName,omitempty"`
	Members          []spaceMemberView                  `json:"members"`
	Artifacts        []domain.SpaceArtifact             `json:"artifacts"`
	Threads          []spacetimelinestore.ThreadSummary `json:"threads"`
	Lanes            []spaceLane                        `json:"lanes"`
	PendingApprovals int                                `json:"pendingApprovals"`
	LiveRuns         int                                `json:"liveRuns"`
}

type spaceListItem struct {
	domain.RequirementSpace
	Title       string            `json:"title"`
	Requirement *spaceRequirement `json:"requirement,omitempty"`
	repo.RoomSignal
}

const spaceTimelineFailure = "暂时无法访问会话消息或子线程"

func (d *deps) spaceTimelineStorage() spacetimelinestore.Store {
	if d == nil || d.fixedExecution || d.repo == nil {
		return nil
	}
	return d.repo.SpacesRepo
}

func respondSpaceTimelineError(c *gin.Context, err error, missing string) {
	switch {
	case errors.Is(err, spacetimelinestore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": missing})
	case errors.Is(err, spacetimelinestore.ErrInvalidOrigin), errors.Is(err, spacetimelinestore.ErrInvalidRun), errors.Is(err, spacetimelinestore.ErrInvalidTitle):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": spaceTimelineFailure})
	}
}

const spaceRegistrationFailure = "暂时无法访问会话资料"

func (d *deps) spaceStorage() spacestore.Store {
	if d == nil || d.fixedExecution || d.repo == nil {
		return nil
	}
	return d.repo.SpacesRepo
}

func respondSpaceRegistrationError(c *gin.Context, err error, missing string) {
	switch {
	case errors.Is(err, spacestore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": missing})
	case errors.Is(err, spacestore.ErrProject), errors.Is(err, spacestore.ErrIssue), errors.Is(err, spacestore.ErrMember):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, spacestore.ErrIssueChanged):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": spaceRegistrationFailure})
	}
}

// loadSpace resolves the room behind :id and checks access. Rooms created
// before spaces existed read as a plain conversation.
func (h *spacesHandlers) loadSpace(c *gin.Context, write bool) (domain.ChatRoom, domain.RequirementSpace, bool) {
	storage := h.spaceTimelineStorage()
	if storage == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": spaceTimelineFailure})
		return domain.ChatRoom{}, domain.RequirementSpace{}, false
	}
	room, err := storage.TimelineRoom(c.Request.Context(), c.Param("id"))
	if err != nil {
		respondSpaceTimelineError(c, err, "会话不存在")
		return room, domain.RequirementSpace{}, false
	}
	if !h.rooms.roomAccess(c, room.ProjectID, write) {
		return room, domain.RequirementSpace{}, false
	}
	space, err := h.spaceStorage().SpaceForRoom(c.Request.Context(), room)
	if err != nil {
		respondSpaceRegistrationError(c, err, "会话不存在")
		return room, domain.RequirementSpace{}, false
	}
	return room, space, true
}

// requirementOf returns the linked issue, or nil when there is none or it
// was deleted.
func (h *spacesHandlers) requirementOf(space domain.RequirementSpace) *spaceRequirement {
	if space.IssueID == "" {
		return nil
	}
	issue, ok := h.repo.Issue(space.IssueID)
	if !ok {
		return nil
	}
	return &spaceRequirement{ID: issue.ID, Number: issue.Number, Title: issue.Title, Status: issue.Status, Priority: issue.Priority, Updated: issue.UpdatedAt}
}

func (h *spacesHandlers) post(ctx context.Context, room domain.ChatRoom, msg domain.ChatMessage) (domain.ChatMessage, error) {
	if msg.ID == "" {
		msg.ID = newChatID("msg")
	}
	msg.RoomID = room.ID
	return h.spaceTimelineStorage().PostSpaceMessage(ctx, room.ProjectID, msg)
}

func (h *spacesHandlers) spaces(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodGet:
		projectID := strings.TrimSpace(c.Query("projectId"))
		if projectID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "projectId is required"})
			return
		}
		if _, ok := h.repo.Project(projectID); !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "project not found"})
			return
		}
		if !h.rooms.roomAccess(c, projectID, false) {
			return
		}
		rooms, err := h.spaceStorage().SpaceRooms(c.Request.Context(), projectID)
		if err != nil {
			respondSpaceRegistrationError(c, err, "会话不存在")
			return
		}
		ids := make([]string, len(rooms))
		for i, room := range rooms {
			ids[i] = room.ID
		}
		signals := h.repo.RoomSignals(ids)
		out := make([]spaceListItem, 0, len(rooms))
		for _, room := range rooms {
			space, err := h.spaceStorage().SpaceForRoom(c.Request.Context(), room)
			if err != nil {
				respondSpaceRegistrationError(c, err, "会话不存在")
				return
			}
			space.UpdatedAt = room.UpdatedAt
			out = append(out, spaceListItem{RequirementSpace: space, Title: room.Name, Requirement: h.requirementOf(space), RoomSignal: signals[room.ID]})
		}
		c.JSON(http.StatusOK, out)
	case http.MethodPost:
		h.createSpace(c)
	default:
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	}
}

type spaceMemberRequest struct {
	UserID int64  `json:"userId"`
	Title  string `json:"title"`
}

func (h *spacesHandlers) createSpace(c *gin.Context) {
	var req struct {
		ProjectID    string               `json:"projectId"`
		Title        string               `json:"title"`
		Summary      string               `json:"summary"`
		CreatorTitle string               `json:"creatorTitle"`
		Members      []spaceMemberRequest `json:"members"`
		// IssueID opens the conversation for an existing requirement; if one
		// already carries it, that conversation is returned instead.
		IssueID string `json:"issueId"`
	}
	if !decode(c, &req) {
		return
	}
	req.ProjectID, req.Title, req.Summary = strings.TrimSpace(req.ProjectID), strings.TrimSpace(req.Title), strings.TrimSpace(req.Summary)
	if req.ProjectID == "" || req.Title == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请填写项目和会话标题"})
		return
	}
	if len([]rune(req.Title)) > 80 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "标题不能超过 80 个字"})
		return
	}
	if len([]rune(req.Summary)) > 4000 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "描述不能超过 4000 个字"})
		return
	}
	if _, ok := h.repo.Project(req.ProjectID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "project not found"})
		return
	}
	if !h.rooms.roomAccess(c, req.ProjectID, true) {
		return
	}
	req.IssueID = strings.TrimSpace(req.IssueID)
	roster := h.rosterIndex(req.ProjectID)
	userID, author := h.rooms.roomActor(c)
	room := domain.ChatRoom{ID: newChatID("room"), ProjectID: req.ProjectID, Name: req.Title, CreatedBy: userID}
	reg := spacestore.Registration{Room: room, Summary: req.Summary, IssueID: req.IssueID}
	if userID > 0 {
		name := author
		if member, ok := roster[userID]; ok {
			name = member.Name
		}
		reg.Creator = &domain.SpaceMember{UserID: userID, Name: name, Title: roomTrim(req.CreatorTitle, 20), AddedBy: userID}
	}
	for _, m := range req.Members {
		reg.Members = append(reg.Members, domain.SpaceMember{UserID: m.UserID, Name: roster[m.UserID].Name,
			Title: roomTrim(m.Title, 20), AddedBy: userID})
	}
	if req.IssueID != "" {
		reg.Milestone = &domain.ChatMessage{ID: newChatID("msg"), UserID: userID, Author: author, Kind: domain.ChatKindMilestone}
	}
	registered, err := h.spaceStorage().RegisterSpace(c.Request.Context(), reg)
	if err != nil {
		respondSpaceRegistrationError(c, err, "会话不存在")
		return
	}
	if !registered.Created {
		if view, ok := h.loadSpaceView(c, registered.Room.ID); ok {
			h.respondSpaceView(c, registered.Room, registered.Space, http.StatusOK, view)
		}
		return
	}
	h.respondSpaceView(c, registered.Room, registered.Space, http.StatusCreated, spaceViewData{
		artifacts: []domain.SpaceArtifact{}, threads: []spacetimelinestore.ThreadSummary{},
		members: registered.Members,
	})
}

func (h *spacesHandlers) rosterIndex(projectID string) map[int64]domain.ChatMember {
	out := map[int64]domain.ChatMember{}
	for _, m := range h.rooms.projectRoster(projectID) {
		out[m.UserID] = m
	}
	return out
}

func memberViews(members []domain.SpaceMember, roster map[int64]domain.ChatMember) []spaceMemberView {
	out := make([]spaceMemberView, 0, len(members))
	for _, member := range members {
		out = append(out, spaceMemberView{SpaceMember: member, ProjectRole: roster[member.UserID].Role})
	}
	return out
}

type spaceViewData struct {
	members    []domain.SpaceMember
	artifacts  []domain.SpaceArtifact
	threads    []spacetimelinestore.ThreadSummary
	dispatches []domain.ChatMessage
}

func (h *spacesHandlers) loadSpaceView(c *gin.Context, roomID string) (spaceViewData, bool) {
	artifacts, ok := loadArtifactMetadata(c, h.spaceArtifactStorage(), roomID)
	if !ok {
		return spaceViewData{}, false
	}
	timeline, err := h.loadSpaceTimeline(c.Request.Context(), roomID)
	if err != nil {
		respondSpaceTimelineError(c, err, "会话不存在")
		return spaceViewData{}, false
	}
	members, err := h.spaceStorage().ListSpaceMembers(c.Request.Context(), roomID)
	if err != nil {
		respondSpaceRegistrationError(c, err, "会话不存在")
		return spaceViewData{}, false
	}
	timeline.artifacts, timeline.members = artifacts, members
	return timeline, true
}

func (h *spacesHandlers) loadSpaceTimeline(ctx context.Context, roomID string) (spaceViewData, error) {
	storage := h.spaceTimelineStorage()
	threads, err := storage.SpaceThreadSummaries(ctx, roomID)
	if err != nil {
		return spaceViewData{}, err
	}
	dispatches, err := storage.SpaceDispatches(ctx, roomID)
	if err != nil {
		return spaceViewData{}, err
	}
	return spaceViewData{threads: threads, dispatches: dispatches}, nil
}

func (h *spacesHandlers) respondSpaceView(c *gin.Context, room domain.ChatRoom, space domain.RequirementSpace, status int, data spaceViewData) {
	v := spaceView{RequirementSpace: space, Title: room.Name, Requirement: h.requirementOf(space), Artifacts: data.artifacts, Threads: data.threads}
	if project, ok := h.repo.Project(room.ProjectID); ok {
		v.ProjectName = project.Name
	}
	v.Members = memberViews(data.members, h.rosterIndex(room.ProjectID))
	v.Lanes = h.lanes(space, data)
	sig := h.repo.RoomSignals([]string{room.ID})[room.ID]
	v.PendingApprovals, v.LiveRuns = sig.PendingApprovals, sig.LiveRuns
	c.JSON(status, v)
}

func (h *spacesHandlers) space(c *gin.Context) {
	room, space, ok := h.loadSpace(c, c.Request.Method != http.MethodGet)
	if !ok {
		return
	}
	switch c.Request.Method {
	case http.MethodGet:
		if view, ok := h.loadSpaceView(c, room.ID); ok {
			h.respondSpaceView(c, room, space, http.StatusOK, view)
		}
	case http.MethodPatch:
		var req struct {
			Title   *string `json:"title"`
			Summary *string `json:"summary"`
			Pinned  *bool   `json:"pinned"`
		}
		if !decode(c, &req) {
			return
		}
		view, ok := h.loadSpaceView(c, room.ID)
		if !ok {
			return
		}
		if req.Title != nil {
			title := strings.TrimSpace(*req.Title)
			if title == "" || len([]rune(title)) > 80 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "标题需要 1 到 80 个字"})
				return
			}
			req.Title = &title
		}
		if req.Summary != nil {
			if len([]rune(*req.Summary)) > 4000 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "描述不能超过 4000 个字"})
				return
			}
			summary := strings.TrimSpace(*req.Summary)
			req.Summary = &summary
		}
		room, space, err := h.spaceStorage().ChangeSpace(c.Request.Context(), room.ProjectID, room.ID,
			spacestore.Change{Title: req.Title, Summary: req.Summary, Pinned: req.Pinned})
		if err != nil {
			respondSpaceRegistrationError(c, err, "会话不存在")
			return
		}
		h.respondSpaceView(c, room, space, http.StatusOK, view)
	default:
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	}
}

var issuePriorities = map[string]bool{"urgent": true, "high": true, "medium": true, "low": true}

// requirement turns the conversation into a platform requirement the user
// asked for: it creates the issue, links it and notes it on the timeline.
// A conversation carries at most one requirement.
func (h *spacesHandlers) requirement(c *gin.Context) {
	room, space, ok := h.loadSpace(c, true)
	if !ok {
		return
	}
	if existing := h.requirementOf(space); existing != nil {
		c.JSON(http.StatusConflict, gin.H{"error": fmt.Sprintf("这个会话已经关联了需求 #%d", existing.Number)})
		return
	}
	var req struct {
		Title       string `json:"title"`
		Description string `json:"description"`
		Priority    string `json:"priority"`
	}
	if !decode(c, &req) {
		return
	}
	req.Title, req.Description = strings.TrimSpace(req.Title), strings.TrimSpace(req.Description)
	if req.Title == "" || len([]rune(req.Title)) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "需求标题需要 1 到 200 个字"})
		return
	}
	if len([]rune(req.Description)) > 8000 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "需求描述不能超过 8000 个字"})
		return
	}
	if req.Priority == "" {
		req.Priority = "medium"
	}
	if !issuePriorities[req.Priority] {
		c.JSON(http.StatusBadRequest, gin.H{"error": "优先级只能是 urgent、high、medium 或 low"})
		return
	}
	view, ok := h.loadSpaceView(c, room.ID)
	if !ok {
		return
	}
	userID, author := h.rooms.roomActor(c)
	issue, err := h.createIssue(room, req.Title, req.Description, req.Priority, userID, author)
	if err != nil {
		respond(c, err)
		return
	}
	note := domain.ChatMessage{ID: newChatID("msg"), UserID: userID, Author: author, Kind: domain.ChatKindMilestone,
		IssueID: issue.ID, IssueNumber: issue.Number, IssueTitle: issue.Title,
		Body: fmt.Sprintf("建了需求 #%d「%s」", issue.Number, issue.Title)}
	room, space, err = h.spaceStorage().ChangeSpace(c.Request.Context(), room.ProjectID, room.ID,
		spacestore.Change{IssueID: issue.ID, ExpectedIssueID: &space.IssueID, Milestone: &note})
	if err != nil {
		respondSpaceRegistrationError(c, err, "会话不存在")
		return
	}
	h.respondSpaceView(c, room, space, http.StatusCreated, view)
}

func (h *spacesHandlers) createIssue(room domain.ChatRoom, title, description, priority string, userID int64, author string) (domain.Issue, error) {
	issue := domain.Issue{
		ID: newChatID("iss"), ProjectID: room.ProjectID, Title: title, Description: description,
		Status: "todo", Priority: priority, Kind: "issue", Source: "local",
	}
	if userID > 0 {
		issue.AssigneeUserID = userID
	}
	issue.AppendOperation(domain.IssueOperation{Actor: author, ActorUserID: userID, Action: "create", Detail: "从会话「" + room.Name + "」建需求"})
	if err := h.repo.PutIssue(issue); err != nil {
		return issue, err
	}
	stored, _ := h.repo.Issue(issue.ID)
	return stored, nil
}

func (h *spacesHandlers) members(c *gin.Context) {
	room, _, ok := h.loadSpace(c, c.Request.Method != http.MethodGet)
	if !ok {
		return
	}
	roster := h.rosterIndex(room.ProjectID)
	ctx := c.Request.Context()
	store := h.spaceStorage()
	switch c.Request.Method {
	case http.MethodGet:
		ids := make([]int64, 0, len(roster))
		for id := range roster {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		list := make([]domain.ChatMember, 0, len(ids))
		for _, id := range ids {
			list = append(list, roster[id])
		}
		members, err := store.ListSpaceMembers(ctx, room.ID)
		if err != nil {
			respondSpaceRegistrationError(c, err, "会话不存在")
			return
		}
		c.JSON(http.StatusOK, gin.H{"members": memberViews(members, roster), "roster": list})
		return
	case http.MethodPost:
		var req spaceMemberRequest
		if !decode(c, &req) {
			return
		}
		member, ok := roster[req.UserID]
		if !ok {
			c.JSON(http.StatusBadRequest, gin.H{"error": "只能邀请项目成员，请先把 TA 加入项目"})
			return
		}
		userID, author := h.rooms.roomActor(c)
		title := roomTrim(req.Title, 20)
		body := "邀请了 " + member.Name
		if title != "" {
			body += "（" + title + "）"
		}
		invite := domain.ChatMessage{ID: newChatID("msg"), UserID: userID, Author: author, Kind: domain.ChatKindMilestone, Body: body}
		if err := store.SetSpaceMember(ctx, room.ProjectID, domain.SpaceMember{SpaceID: room.ID, UserID: req.UserID,
			Name: member.Name, Title: title, AddedBy: userID}, &invite); err != nil {
			respondSpaceRegistrationError(c, err, "会话不存在")
			return
		}
	case http.MethodDelete:
		id, err := strconv.ParseInt(c.Query("userId"), 10, 64)
		if err != nil || id <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "userId is required"})
			return
		}
		if err := store.RemoveSpaceMember(ctx, room.ProjectID, room.ID, id); err != nil {
			respondSpaceRegistrationError(c, err, "会话不存在")
			return
		}
	default:
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
		return
	}
	members, err := store.ListSpaceMembers(ctx, room.ID)
	if err != nil {
		respondSpaceRegistrationError(c, err, "会话不存在")
		return
	}
	c.JSON(http.StatusOK, memberViews(members, roster))
}

func (h *spacesHandlers) threads(c *gin.Context) {
	room, _, ok := h.loadSpace(c, c.Request.Method != http.MethodGet)
	if !ok {
		return
	}
	switch c.Request.Method {
	case http.MethodGet:
		list, err := h.spaceTimelineStorage().SpaceThreadSummaries(c.Request.Context(), room.ID)
		if err != nil {
			respondSpaceTimelineError(c, err, "会话不存在")
			return
		}
		c.JSON(http.StatusOK, list)
	case http.MethodPost:
		var req struct {
			Title     string `json:"title"`
			RunID     string `json:"runId"`
			MessageID string `json:"messageId"`
		}
		if !decode(c, &req) {
			return
		}
		thread, err := h.ensureThread(c, room, req.Title, req.RunID, req.MessageID)
		if err != nil {
			respondSpaceTimelineError(c, err, "会话不存在")
			return
		}
		c.JSON(http.StatusOK, thread)
	default:
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	}
}

func (h *spacesHandlers) ensureThread(c *gin.Context, room domain.ChatRoom, title, runID, originID string) (domain.SpaceThread, error) {
	userID, _ := h.rooms.roomActor(c)
	return h.spaceTimelineStorage().EnsureSpaceThread(c.Request.Context(), room.ProjectID, domain.SpaceThread{
		ID: newChatID("thr"), SpaceID: room.ID, Title: title, RunID: strings.TrimSpace(runID),
		MessageID: strings.TrimSpace(originID), CreatedBy: userID,
	})
}

func (h *spacesHandlers) messages(c *gin.Context) {
	room, space, ok := h.loadSpace(c, c.Request.Method != http.MethodGet)
	if !ok {
		return
	}
	switch c.Request.Method {
	case http.MethodGet:
		threadID := strings.TrimSpace(c.Query("threadId"))
		page, err := h.spaceTimelineStorage().SpaceTimeline(c.Request.Context(), room.ID, threadID, 200)
		if err != nil {
			respondSpaceTimelineError(c, err, "子线程不存在")
			return
		}
		if threadID != "" {
			c.JSON(http.StatusOK, h.reconcileAI(room, page))
			return
		}
		synced := h.rooms.syncRoomRuns(room, page)
		main := synced[:0:0]
		for _, m := range synced {
			if m.ThreadID == "" {
				main = append(main, m)
			}
		}
		c.JSON(http.StatusOK, h.reconcileAI(room, main))
	case http.MethodPost:
		var req struct {
			Body         string `json:"body"`
			ThreadID     string `json:"threadId"`
			ToAI         bool   `json:"toAi"`
			Model        string `json:"model"`
			ApprovalMode string `json:"approvalMode"`
			AISessionID  string `json:"aiSessionId"`
			Attachments  []struct {
				ID string `json:"id"`
			} `json:"attachments"`
		}
		if !decode(c, &req) {
			return
		}
		body := strings.TrimSpace(req.Body)
		if body == "" && len(req.Attachments) == 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "消息不能为空"})
			return
		}
		if len(req.Attachments) > workbenchAttachmentCount {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("一条消息最多附加 %d 个文件", workbenchAttachmentCount)})
			return
		}
		if len([]rune(body)) > 4000 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "消息不能超过 4000 个字"})
			return
		}
		threadID := strings.TrimSpace(req.ThreadID)
		userID, author := h.rooms.roomActor(c)
		var attachments []domain.AssistantAttachment
		for _, a := range req.Attachments {
			record, _, err := loadWorkbenchAttachment(userID, a.ID)
			if userID == 0 || err != nil || record.ProjectID != room.ProjectID {
				c.JSON(http.StatusBadRequest, gin.H{"error": "附件不存在或不属于当前用户和项目，请重新上传"})
				return
			}
			attachments = append(attachments, record.AssistantAttachment)
		}
		msg, err := h.post(c.Request.Context(), room, domain.ChatMessage{UserID: userID, Author: author, Kind: "text", Body: body, ThreadID: threadID, ToAI: req.ToAI, Attachments: attachments})
		if err != nil {
			respondSpaceTimelineError(c, err, "子线程不存在")
			return
		}
		out := gin.H{"message": msg}
		if req.ToAI {
			reply := h.askAI(c, room, space, msg, strings.TrimSpace(req.Model), strings.TrimSpace(req.ApprovalMode), strings.TrimSpace(req.AISessionID))
			out["reply"] = reply
		}
		c.JSON(http.StatusCreated, out)
	default:
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	}
}

// attachment serves a file posted in the space to anyone who can read it.
func (h *spacesHandlers) attachment(c *gin.Context) {
	room, _, ok := h.loadSpace(c, false)
	if !ok {
		return
	}
	id := c.Param("attachmentId")
	if !validWorkbenchAttachmentID(id) {
		c.JSON(http.StatusNotFound, gin.H{"error": "附件不存在"})
		return
	}
	msg, err := h.spaceStorage().SpaceAttachmentMessage(c.Request.Context(), room.ID, id)
	if err != nil {
		respondSpaceRegistrationError(c, err, "附件不在这个会话里")
		return
	}
	record, file, err := openWorkbenchAttachment(msg.UserID, id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "附件不存在"})
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || record.ProjectID != room.ProjectID {
		c.JSON(http.StatusNotFound, gin.H{"error": "附件不存在"})
		return
	}
	disposition := "attachment"
	if strings.HasPrefix(record.MimeType, "image/") && record.MimeType != "image/svg+xml" && c.Query("download") == "" {
		disposition = "inline"
	}
	c.Header("Content-Type", record.MimeType)
	c.Header("Cache-Control", "private, max-age=86400")
	c.Header("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": record.Name}))
	http.ServeContent(c.Writer, c.Request, record.Name, info.ModTime(), file)
}
