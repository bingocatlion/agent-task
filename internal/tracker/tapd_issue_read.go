// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"fmt"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func ProjectTAPDServer(projectID string, servers []domain.MCPServerDefinition) (domain.MCPServerDefinition, bool) {
	var projectServers []domain.MCPServerDefinition
	for _, server := range servers {
		if server.Scope == "project" && server.ProjectID == projectID && projectTrackerKindMatch("tapd", server) {
			projectServers = append(projectServers, server)
		}
	}
	return findCatalogHTTP(projectServers, []string{"tapd-delivery", "tapd"}, []string{"tapd"})
}

// ReadTAPDIssue fetches only the requested record through the project's
// authenticated MCP asset. The pasted URL identifies the item, never the
// endpoint we contact.
func ReadTAPDIssue(ctx context.Context, project domain.Project, owner domain.User, server domain.MCPServerDefinition, ref TAPDStoryRef, at time.Time) (domain.Issue, []string, error) {
	binding, err := bindProjectOwnerTrackerMCP("tapd", domain.SyncConfig{}, []domain.MCPServerDefinition{server}, project.ID, owner)
	if err != nil {
		return domain.Issue{}, nil, apperr.New(apperr.Unavailable, err.Error())
	}
	raw, err := callTAPDRecordGetContext(ctx, NewMCPClient(binding.URL, binding.Headers), ref.Kind, ref.WorkspaceID, ref.StoryID)
	if err != nil {
		return domain.Issue{}, nil, apperr.New(apperr.Upstream, "TAPD 工作项读取失败")
	}
	st, err := pickTAPDRecord(raw, ref.Kind, ref.StoryID)
	if err != nil {
		return domain.Issue{}, nil, apperr.New(apperr.Upstream, "TAPD 未返回所请求的工作项")
	}
	kind := "requirement"
	if ref.Kind == "bug" {
		kind = "bug"
	}
	issue, assignee := tapdIssueContent(st, ref.WorkspaceID, ref.Kind, kind, false, at)
	issue.ProjectID = project.ID
	return issue, tapdOwnerMatchNames(assignee), nil
}

// TAPDImportIDs maintains the historically preferred public issue ID and
// provides a deterministic qualified ID when another source occupies it.
func TAPDImportIDs(ref TAPDStoryRef) (string, string) {
	preferred := "tapd-" + ref.StoryID
	if ref.Kind == "task" {
		preferred = "tapd-task-" + ref.StoryID
	}
	return preferred, fmt.Sprintf("tapd-%s-%s-%s", ref.WorkspaceID, ref.Kind, ref.StoryID)
}
