package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

var errEvolutionRunStorageUnavailable = errors.New("运行存储暂不可用")

// Replay comparison: what one replay ran and how each node ended against
// the source run, so a reviewer can see what the candidate body changed
// without opening both runs side by side.

type evoReplayNodeSide struct {
	Status   string `json:"status,omitempty"`
	Rework   int    `json:"rework,omitempty"`
	Decision string `json:"decision,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type evoReplayNode struct {
	ID      string             `json:"id"`
	Name    string             `json:"name"`
	Type    string             `json:"type,omitempty"`
	Shaped  bool               `json:"shaped,omitempty"`
	Reused  bool               `json:"reused,omitempty"`
	Changed bool               `json:"changed,omitempty"`
	Source  *evoReplayNodeSide `json:"source,omitempty"`
	Replay  *evoReplayNodeSide `json:"replay,omitempty"`
}

type evoReplayCompare struct {
	ReplayID     string          `json:"replayId"`
	SourceRunID  string          `json:"sourceRunId"`
	RunID        string          `json:"runId,omitempty"`
	WorkflowName string          `json:"workflowName,omitempty"`
	Input        string          `json:"input,omitempty"`
	Nodes        []evoReplayNode `json:"nodes"`
}

const (
	evoReplayInputMax  = 240
	evoReplayReasonMax = 200
)

func evoReplaySide(nr *domain.NodeRun) *evoReplayNodeSide {
	if nr == nil || nr.Status == "" || nr.Status == "pending" {
		return nil
	}
	side := &evoReplayNodeSide{Status: nr.Status, Rework: nr.ReworkCount}
	if g := nr.GateResult; g != nil {
		side.Decision = g.Decision
		side.Reason = domain.TrimEvoText(firstNonEmpty(g.Reason, g.Summary), evoReplayReasonMax)
	} else if nr.Status == "failed" {
		side.Reason = domain.TrimEvoText(nr.Error, evoReplayReasonMax)
	}
	return side
}

// replayCompare lists the source run's and the replay run's nodes in SOP
// order with their end states.
func (h *evolutionHandlers) replayCompare(c *gin.Context) {
	p, ok := h.repo.EvoProposal(c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "提案不存在"})
		return
	}
	if !h.requireProjectReader(c, p.ProjectID) {
		return
	}
	replays, err := h.repo.ReadEvoReplays(p.ID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "回放记录暂不可用"})
		return
	}
	var replay domain.EvoReplay
	found := false
	for _, r := range replays {
		if r.ID == c.Param("rid") {
			replay, found = r, true
			break
		}
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "回放不存在"})
		return
	}
	source, status := h.readReplayComparisonRun(replay.SourceRunID, p.ProjectID)
	switch status {
	case http.StatusNotFound:
		c.JSON(http.StatusNotFound, gin.H{"error": "原运行已被删除"})
		return
	case http.StatusForbidden:
		c.JSON(http.StatusForbidden, gin.H{"error": "原运行不属于提案项目"})
		return
	case http.StatusServiceUnavailable:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "运行存储暂不可用"})
		return
	}
	out := evoReplayCompare{ReplayID: replay.ID, SourceRunID: replay.SourceRunID, RunID: replay.RunID,
		WorkflowName: source.WorkflowSnapshot.Name, Input: domain.TrimEvoText(source.Input, evoReplayInputMax), Nodes: []evoReplayNode{}}
	shapedRun := source
	var run domain.Run
	hasRun := false
	if replay.RunID != "" {
		run, status = h.readReplayComparisonRun(replay.RunID, p.ProjectID)
		switch status {
		case http.StatusForbidden:
			c.JSON(http.StatusForbidden, gin.H{"error": "回放运行不属于提案项目"})
			return
		case http.StatusServiceUnavailable:
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "运行存储暂不可用"})
			return
		case http.StatusOK:
			hasRun = true
			shapedRun = run
		}
	}
	shaped := map[string]bool{}
	if asset, ok := h.loadAsset(p.AssetKind, p.AssetID); ok {
		shaped = h.assetNodeIDs(shapedRun, asset)
	}
	reused := map[string]bool{}
	for _, id := range replay.ReusedNodes {
		reused[id] = true
	}
	for _, node := range shapedRun.WorkflowSnapshot.Nodes {
		item := evoReplayNode{ID: node.ID, Name: strings.TrimSpace(node.Name), Type: node.Type, Shaped: shaped[node.ID], Reused: reused[node.ID]}
		if item.Name == "" {
			item.Name = node.ID
		}
		item.Source = evoReplaySide(source.Nodes[node.ID])
		if hasRun && !item.Reused {
			item.Replay = evoReplaySide(run.Nodes[node.ID])
		}
		if item.Source == nil && item.Replay == nil && !item.Reused {
			continue
		}
		if !item.Reused && (item.Source == nil) != (item.Replay == nil) {
			item.Changed = hasRun
		} else if item.Source != nil && item.Replay != nil {
			item.Changed = item.Source.Status != item.Replay.Status || item.Source.Rework != item.Replay.Rework || item.Source.Decision != item.Replay.Decision
		}
		out.Nodes = append(out.Nodes, item)
	}
	c.JSON(http.StatusOK, out)
}

func (h *evolutionHandlers) readReplayComparisonRun(id, projectID string) (domain.Run, int) {
	run, err := h.runHTTPStorage().RunWithNodes(id)
	return h.scopeEvolutionRun(id, projectID, run, err)
}

func (h *evolutionHandlers) readEvolutionRun(id, projectID string) (domain.Run, int) {
	reader, ok := h.runHTTPStorage().(runstore.RunSnapshotReader)
	if !ok {
		return domain.Run{}, http.StatusServiceUnavailable
	}
	run, err := reader.ReadRunSnapshot(id)
	return h.scopeEvolutionRun(id, projectID, run, err)
}

func (h *evolutionHandlers) scopeEvolutionRun(id, projectID string, run domain.Run, err error) (domain.Run, int) {
	if err != nil {
		return domain.Run{}, http.StatusServiceUnavailable
	}
	if run.ID == "" || run.ID != id {
		return domain.Run{}, http.StatusNotFound
	}
	if run.IsWorkspace() {
		return domain.Run{}, http.StatusForbidden
	}
	runProject := strings.TrimSpace(run.ExecutionContext.ProjectID)
	if runProject == "" {
		scope, found, err := h.runHTTPStorage().RunAccess(id)
		if err != nil {
			return domain.Run{}, http.StatusServiceUnavailable
		}
		if !found || scope.ID != id || scope.PersonalWorkspace {
			return domain.Run{}, http.StatusForbidden
		}
		runProject = scope.ProjectID
	}
	if runProject != projectID {
		return domain.Run{}, http.StatusForbidden
	}
	return run, http.StatusOK
}
