package httpapi

import (
	"net/http"
	"sort"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"github.com/gin-gonic/gin"
)

type evoFindingRun struct {
	RunID        string    `json:"runId"`
	NodeID       string    `json:"nodeId,omitempty"`
	CreatedAt    time.Time `json:"createdAt"`
	WorkflowName string    `json:"workflowName,omitempty"`
	IssueTitle   string    `json:"issueTitle,omitempty"`
	Status       string    `json:"status"`
	Detail       string    `json:"detail,omitempty"`
	Unavailable  bool      `json:"unavailable,omitempty"`
}

func (h *evolutionHandlers) findingRuns(c *gin.Context) {
	f, ok := h.repo.EvoFinding(c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "问题不存在"})
		return
	}
	if !h.requireProjectReader(c, f.ProjectID) {
		return
	}
	var executionRuns sopDetectionRuns
	if f.SelectedSOPDetection {
		_, runs, _, available := h.sopDetectionStores()
		if !available || h.runHTTP == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
			return
		}
		executionRuns = runs
	}
	key := c.Query("cluster")
	var occurrences []domain.EvoClusterOccurrence
	nodeID, complete, expected := "", false, 0
	if len(f.Clusters) > 0 {
		var cluster *domain.EvoSignalCluster
		for i := range f.Clusters {
			x := &f.Clusters[i]
			id := x.ID
			if id == "" {
				id = "legacy-" + strconv.Itoa(i)
			}
			if id == key {
				cluster = x
				break
			}
		}
		if cluster == nil {
			c.JSON(http.StatusNotFound, gin.H{"error": "报错分组已变化，请刷新问题列表"})
			return
		}
		nodeID, expected = cluster.NodeID, cluster.Runs
		occurrences = cluster.Occurrences
		complete = cluster.ID != "" && len(occurrences) == cluster.Runs
		if len(occurrences) == 0 && cluster.RunID != "" {
			occurrences = []domain.EvoClusterOccurrence{{RunID: cluster.RunID, Detail: cluster.Label, CreatedAt: cluster.LastSeenAt}}
		}
	} else {
		if key != "" {
			c.JSON(http.StatusNotFound, gin.H{"error": "报错分组不存在"})
			return
		}
		for _, sig := range f.Signals {
			occurrences = append(occurrences, domain.EvoClusterOccurrence{RunID: sig.RunID, Detail: sig.Detail, CreatedAt: sig.CreatedAt})
		}
		if len(occurrences) == 0 {
			for _, id := range f.SampleRunIDs {
				occurrences = append(occurrences, domain.EvoClusterOccurrence{RunID: id})
			}
		}
		expected = len(f.SampleRunIDs)
	}
	byRun := map[string]domain.EvoClusterOccurrence{}
	for _, o := range occurrences {
		if o.RunID == "" {
			continue
		}
		old, exists := byRun[o.RunID]
		if !exists || o.CreatedAt.After(old.CreatedAt) {
			byRun[o.RunID] = o
		}
	}
	items := make([]evoFindingRun, 0, len(byRun))
	for id, o := range byRun {
		item := evoFindingRun{RunID: id, NodeID: nodeID, CreatedAt: o.CreatedAt, Status: "unavailable", Unavailable: true}
		var run domain.Run
		if f.SelectedSOPDetection {
			var err error
			run, err = readSOPRun(executionRuns, f.ProjectID, id)
			if err != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
				return
			}
		} else {
			snapshot, status := h.readEvolutionRun(id, f.ProjectID)
			if status == http.StatusServiceUnavailable {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": errEvolutionRunStorageUnavailable.Error()})
				return
			}
			if status == http.StatusOK && !snapshot.ExecutionContext.IsEvolutionReplay() {
				run = snapshot
			}
		}
		if run.ID != "" {
			item.Unavailable = false
			item.Detail = domain.TrimEvoText(o.Detail, 400)
			item.Status = run.Status
			item.WorkflowName = run.WorkflowSnapshot.Name
			item.IssueTitle = domain.TrimEvoText(run.Input, 120)
			if h.runHTTP == nil || h.issueStore != nil {
				if issue, exists := h.issueStorage().Issue(run.ExecutionContext.IssueID); exists && issue.ProjectID == f.ProjectID {
					item.IssueTitle = issue.Title
				}
			}
			if item.CreatedAt.IsZero() {
				item.CreatedAt = run.UpdatedAt
			}
			if n := run.Nodes[nodeID]; n != nil && n.Status == "succeeded" && n.ReworkCount > 0 {
				item.Status = "reworked"
			}
		}
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].CreatedAt.After(items[j].CreatedAt)
		}
		return items[i].RunID < items[j].RunID
	})
	c.JSON(http.StatusOK, gin.H{"items": items, "complete": complete, "total": expected})
}

func (h *evolutionHandlers) requireEvolutionFindingWriter(c *gin.Context, finding domain.EvoFinding) bool {
	if !finding.SelectedSOPDetection {
		return h.requireProjectWriter(c, finding.ProjectID)
	}
	if h.runHTTP == nil || h.projectSettings == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
		return false
	}
	if !h.requireProjectReader(c, finding.ProjectID) || !h.requireProjectWriter(c, finding.ProjectID) {
		return false
	}
	if !h.authRequired() {
		return true
	}
	_, _, accounts, available := h.sopDetectionStores()
	if !available {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
		return false
	}
	if _, err := h.sopDetectionActor(accounts, finding.ProjectID, h.currentUserID(c)); err != nil {
		c.JSON(http.StatusForbidden, gin.H{"error": "只有当前项目的写入成员可以修改该问题"})
		return false
	}
	return true
}
