package httpapi

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"golang.org/x/sync/errgroup"
)

// runSessionView decorates a shared LOOP run conversation with what the history
// list needs to tell it apart: the requirement it serves, its run status and
// whether it already holds a discussion. The stored title is only the LOOP name,
// so without this every run of one LOOP looked identical and untouched runs
// looked ownerless.
type runSessionView struct {
	assistantConversation
	DisplayTitle   string `json:"displayTitle,omitempty"`
	RunStatus      string `json:"runStatus,omitempty"`
	RunStatusLabel string `json:"runStatusLabel,omitempty"`
	// SOPName is kept out of the title and shown on hover instead.
	SOPName string `json:"sopName,omitempty"`
	// MessageCount is omitted when it could not be read, so a failed count
	// never makes a discussed run look untouched and hide it.
	MessageCount *int `json:"messageCount,omitempty"`
	// MessagesPartial is set when this response holds only the tail of a long
	// transcript. The full conversation is loaded separately.
	MessagesPartial bool `json:"messagesPartial,omitempty"`
	// MessagesOffset is the stored index of the first message in that tail.
	MessagesOffset int `json:"messagesOffset,omitempty"`
}

// rootRunConversation reports whether the session is the shared conversation of
// a LOOP run (branches keep their own "分支 · …" titles).
func rootRunConversation(item domain.AssistantSession) bool {
	return item.Shared && strings.TrimSpace(item.RunID) != "" && !strings.HasPrefix(item.ID, "sop-branch-")
}

// decorateRunSessions keeps the relational projection batched. Other execution
// stores read the bounded run headers before using a task title.
func (h *assistantHandlers) decorateRunSessions(items []assistantConversation, issueID string) []runSessionView {
	views := make([]runSessionView, 0, len(items))
	runIDs, sessionIDs := []string{}, []string{}
	for _, item := range items {
		if item.Shared && item.RunID != "" {
			runIDs = append(runIDs, item.RunID)
		}
		if rootRunConversation(item) {
			sessionIDs = append(sessionIDs, item.ID)
		}
	}
	metas := h.runSessionMetas(runIDs)
	counts := h.historyStorage().AssistantSessionMessageCounts(sessionIDs)
	issueIDs := make(map[string]struct{}, len(metas))
	for _, item := range items {
		if meta, ok := metas[item.RunID]; ok && item.Shared && item.ProjectID != "" && meta.ProjectID == item.ProjectID {
			if id := strings.TrimSpace(meta.IssueID); id != "" {
				issueIDs[id] = struct{}{}
			}
		}
	}
	issues := h.runSessionIssues(issueIDs)
	for _, item := range items {
		view := runSessionView{assistantConversation: item}
		if item.Shared && item.RunID != "" {
			view.IssueID = ""
			if meta, ok := metas[item.RunID]; ok && item.ProjectID != "" && meta.ProjectID == item.ProjectID {
				issue := issues[meta.IssueID]
				if issue.ProjectID == item.ProjectID {
					view.IssueID = meta.IssueID
				} else {
					issue = repo.SidebarIssue{}
				}
				if rootRunConversation(item) {
					count, counted := counts[item.ID]
					applyRunSessionMeta(&view, meta, issue, count, counted)
				}
			}
		}
		if issueID == "" || view.IssueID == issueID {
			views = append(views, view)
		}
	}
	disambiguateRunTitles(views, metas)
	return views
}

func (h *assistantHandlers) runSessionMetas(ids []string) map[string]repo.SidebarRunMeta {
	metas := make(map[string]repo.SidebarRunMeta, len(ids))
	if len(ids) == 0 {
		return metas
	}
	if h.runHTTP == nil && h.runStateReader == nil {
		return h.repo.SidebarRunMetas(ids)
	}
	if store, ok := h.runHTTP.(interface {
		SidebarRunMetas([]string) map[string]repo.SidebarRunMeta
	}); ok {
		return store.SidebarRunMetas(ids)
	}
	var workers errgroup.Group
	workers.SetLimit(8)
	var lock sync.Mutex
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		workers.Go(func() error {
			var run domain.Run
			if h.runHTTP != nil {
				header, err := h.runHTTP.RunHeader(id)
				if err != nil {
					return nil
				}
				run = header
			} else {
				state, found := h.executionRunState(id)
				if !found {
					return nil
				}
				run = state
			}
			if run.ID == id {
				lock.Lock()
				metas[id] = repo.SidebarRunMeta{
					ProjectID: run.ExecutionContext.ProjectID, Status: run.Status, WorkflowID: run.WorkflowID,
					Kind: run.Kind, WorkflowName: run.WorkflowSnapshot.Name, Input: run.Input, CreatedAt: run.CreatedAt,
					IssueID: run.ExecutionContext.IssueID, ResponsibleUserID: run.ExecutionContext.ResponsibleUserID,
				}
				lock.Unlock()
			}
			return nil
		})
	}
	_ = workers.Wait()
	return metas
}

func (h *assistantHandlers) runSessionIssues(ids map[string]struct{}) map[string]repo.SidebarIssue {
	issues := make(map[string]repo.SidebarIssue, len(ids))
	if len(ids) == 0 {
		return issues
	}
	store := h.issueStorage()
	if reader, ok := store.(interface {
		IssueSidebarIdentities([]string) map[string]repo.SidebarIssue
	}); ok {
		keys := make([]string, 0, len(ids))
		for id := range ids {
			keys = append(keys, id)
		}
		return reader.IssueSidebarIdentities(keys)
	}
	var workers errgroup.Group
	workers.SetLimit(8)
	var lock sync.Mutex
	for id := range ids {
		workers.Go(func() error {
			if issue, found := store.Issue(id); found && issue.ID == id {
				lock.Lock()
				issues[id] = repo.SidebarIssue{ProjectID: issue.ProjectID, Number: issue.Number, Title: issue.Title}
				lock.Unlock()
			}
			return nil
		})
	}
	_ = workers.Wait()
	return issues
}

// disambiguateRunTitles keeps derived names apart when several runs share one,
// for example a requirement sent through the product and then the backend
// LOOP: the LOOP name is added first, then the start time, and runs started in
// the same minute finally show the second.
func disambiguateRunTitles(views []runSessionView, metas map[string]repo.SidebarRunMeta) {
	derived := func(v runSessionView) bool { return v.DisplayTitle != "" && !v.TitleEdited && !v.TitleGenerated }
	withPart := func(title, part string) string {
		if part == "" || strings.Contains(title, part) {
			return title
		}
		return title + " · " + part
	}
	steps := []func(string, repo.SidebarRunMeta) string{
		func(title string, m repo.SidebarRunMeta) string {
			if !sopRun(m) {
				return title
			}
			return withPart(title, shortWorkflowName(m.WorkflowName))
		},
		func(title string, m repo.SidebarRunMeta) string { return withPart(title, runStartedLabel(m.CreatedAt)) },
		func(title string, m repo.SidebarRunMeta) string {
			minute := runStartedLabel(m.CreatedAt)
			if minute == "" || !strings.HasSuffix(title, minute) {
				return title
			}
			return strings.TrimSuffix(title, minute) + m.CreatedAt.In(assistantClock).Format("1月2日 15:04:05")
		},
	}
	for _, step := range steps {
		taken := map[string]int{}
		for _, v := range views {
			if derived(v) {
				taken[v.DisplayTitle]++
			}
		}
		for i := range views {
			v := &views[i]
			if derived(*v) && taken[v.DisplayTitle] > 1 {
				v.DisplayTitle = step(v.DisplayTitle, metas[v.RunID])
			}
		}
	}
}

// decorateRunSessionView decorates a single conversation opened by its URL, so
// the header shows the same name as the history row.
func (h *assistantHandlers) decorateRunSessionView(item assistantConversation) runSessionView {
	return h.decorateRunSessions([]assistantConversation{item}, "")[0]
}

func applyRunSessionMeta(view *runSessionView, meta repo.SidebarRunMeta, issue repo.SidebarIssue, messageCount int, counted bool) {
	// A retired 自由协作 run or a chat workspace is a conversation, not a LOOP:
	// it has no nodes and stays "waiting" for good, so neither a 待处理 chip
	// nor a LOOP name would mean anything. Only its task names the row.
	if sopRun(meta) {
		view.RunStatus = meta.Status
		view.RunStatusLabel = runSessionStatusLabel(meta.Status)
		view.SOPName = shortWorkflowName(meta.WorkflowName)
	} else {
		meta.WorkflowName = ""
	}
	if counted {
		view.MessageCount = &messageCount
	}
	// A member rename or a generated summary wins over the derived LOOP name.
	if !view.TitleEdited && !view.TitleGenerated {
		if sopRun(meta) {
			view.DisplayTitle = runSessionDisplayTitle(meta, issue)
		} else {
			view.DisplayTitle = runTaskTitle(meta, issue)
		}
	}
	// An untouched run conversation has no human messages, so its participant
	// list is empty and the row looked ownerless. Fall back to the run's
	// responsible user; the client resolves the name from its user directory.
	if len(view.Participants) == 0 {
		if uid := meta.ResponsibleUserID; uid != 0 {
			view.Participants = []domain.AssistantParticipant{{ID: uid}}
		} else if uid := view.UserID; uid != 0 {
			view.Participants = []domain.AssistantParticipant{{ID: uid}}
		}
	}
}

func sopRun(meta repo.SidebarRunMeta) bool {
	return meta.Kind != domain.RunKindWorkspace && meta.WorkflowID != domain.FreeCollaborationWorkflowID && meta.WorkflowID != domain.ConversationWorkspaceWorkflowID
}

// runSessionDisplayTitle names a run conversation after what it does, so the
// history reads as a list of tasks rather than repeated LOOP names: the
// requirement it serves, else the task text it was started with, else the LOOP
// and when it started.
func runSessionDisplayTitle(meta repo.SidebarRunMeta, issue repo.SidebarIssue) string {
	if title := runTaskTitle(meta, issue); title != "" {
		return title
	}
	sop := shortWorkflowName(meta.WorkflowName)
	if sop == "" {
		sop = "LOOP 运行"
	}
	if started := runStartedLabel(meta.CreatedAt); started != "" {
		return sop + " · " + started
	}
	return sop
}

// runTaskTitle is the requirement or task text a run works on, or "".
func runTaskTitle(meta repo.SidebarRunMeta, issue repo.SidebarIssue) string {
	if title := runHeadline(issue.Title); title != "" {
		if issue.Number > 0 {
			return fmt.Sprintf("#%d %s", issue.Number, title)
		}
		return title
	}
	return runHeadline(meta.Input)
}

const runHeadlineRunes = 60

// runHeadline is the first non-empty line of a task text without Markdown
// markers, collapsed to one line and cut to a sidebar-sized length.
func runHeadline(text string) string {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimLeft(strings.TrimSpace(line), "#>*-•· \t")
		line = strings.Join(strings.Fields(strings.ReplaceAll(line, "**", "")), " ")
		if line == "" {
			continue
		}
		if runes := []rune(line); len(runes) > runHeadlineRunes {
			line = strings.TrimSpace(string(runes[:runHeadlineRunes])) + "…"
		}
		return line
	}
	return ""
}

// runStartedLabel is the start time as people read it: "10月22日 17:36".
func runStartedLabel(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(assistantClock).Format("1月2日 15:04")
}

// shortWorkflowName drops the platform suffix so the requirement leads the row.
func shortWorkflowName(name string) string {
	name = strings.TrimSpace(name)
	for _, suffix := range []string{"（Mantis）", "(Mantis)", "（LoopForge）", "(LoopForge)"} {
		name = strings.TrimSpace(strings.TrimSuffix(name, suffix))
	}
	for _, suffix := range []string{" LOOP", " SOP"} {
		if trimmed, ok := strings.CutSuffix(name, suffix); ok {
			return strings.TrimSpace(trimmed)
		}
	}
	return name
}

// runSessionStatusLabel names the run state in the sidebar. "waiting" covers
// both approval gates and paused runs, so it stays neutral instead of claiming
// an approval is pending.
func runSessionStatusLabel(status string) string {
	switch status {
	case "running":
		return "运行中"
	case "waiting":
		return "待处理"
	case "succeeded":
		return "已完成"
	case "failed":
		return "运行失败"
	case "cancelled":
		return "已取消"
	case "pending", "queued":
		return "排队中"
	}
	return ""
}
