// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"reflect"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/tracker"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ issuestore.TAPDIssues = (*IssuesRepo)(nil)

type tapdIssueRead struct {
	project domain.Project
	owner   domain.User
	server  domain.MCPServerDefinition
	ref     tracker.TAPDStoryRef
	started time.Time
}

func (r *IssuesRepo) TAPDIssueSyncAvailable() bool { return r.tapdIndexed }

func (r *IssuesRepo) SyncTAPDIssue(ctx context.Context, command issuestore.TAPDCommand) (domain.Issue, error) {
	if !r.tapdIndexed {
		return domain.Issue{}, apperr.New(apperr.Unavailable, "此执行库尚未启用 TAPD 工作项身份索引")
	}
	var ref tracker.TAPDStoryRef
	importing := command.IssueID == ""
	if importing {
		if command.ProjectID == "" || len(command.RepositoryIDs) == 0 {
			return domain.Issue{}, apperr.New(apperr.Invalid, "请选择导入项目和至少一个代码仓库")
		}
		var err error
		if ref, err = tracker.ParseTAPDStoryURL(command.URL); err != nil {
			return domain.Issue{}, apperr.New(apperr.Invalid, err.Error())
		}
	}
	read, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (tapdIssueRead, error) {
		return r.prepareTAPDIssueRead(ctx, command, ref)
	})
	if err != nil {
		return domain.Issue{}, err
	}
	read.started = time.Now().UTC()
	fetched, handlers, err := tracker.ReadTAPDIssue(ctx, read.project, read.owner, read.server, read.ref, read.started)
	if err != nil {
		return domain.Issue{}, err
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		return r.commitTAPDIssue(ctx, command, read, fetched, handlers)
	})
}

func (r *IssuesRepo) prepareTAPDIssueRead(ctx context.Context, command issuestore.TAPDCommand, ref tracker.TAPDStoryRef) (tapdIssueRead, error) {
	var out tapdIssueRead
	projectID := command.ProjectID
	var previous domain.Issue
	var binding *tapdIdentity
	if command.IssueID != "" {
		var err error
		previous, binding, err = r.readTAPDIssue(ctx, command.IssueID)
		if err != nil {
			return out, err
		}
		projectID = previous.ProjectID
	}
	project, err := r.authorizeTAPDProject(ctx, projectID, command, false)
	if err != nil {
		return out, err
	}
	if command.IssueID != "" {
		ref, err = requireTAPDIdentity(previous, binding)
		if err == nil {
			_, _, _, err = r.findTAPDImport(ctx, ref, project)
		}
	} else {
		_, previous, _, err = r.findTAPDImport(ctx, ref, project)
		if err == nil {
			issue := previous
			issue.ProjectID, issue.Source = projectID, "tapd"
			if issue.Kind == "" {
				issue.Kind = "requirement"
				if ref.Kind == "bug" {
					issue.Kind = "bug"
				}
			}
			err = r.bindTAPDIntake(ctx, &issue, previous, project, command, false)
		}
	}
	if err != nil {
		return out, err
	}
	accounts := AccountsRepo{db: r.db}
	owner, found, err := accounts.readIdentity(ctx, idFilter(project.OwnerID))
	if err != nil {
		return out, err
	}
	if !found {
		return out, apperr.New(apperr.Unavailable, "项目未设置有效的 TAPD Owner")
	}
	server, err := r.projectTAPDServer(ctx, projectID)
	if err != nil {
		return out, err
	}
	return tapdIssueRead{project: project, owner: owner, server: server, ref: ref}, nil
}

func (r *IssuesRepo) readTAPDIssue(ctx context.Context, issueID string) (domain.Issue, *tapdIdentity, error) {
	var doc issueDoc
	opts := options.FindOne().SetProjection(bson.M{"images": 0})
	err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(issueID), opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = issuestore.ErrIssueNotFound
	}
	if err == nil && doc.Deleting {
		err = issuestore.ErrIssueDeleting
	}
	if err != nil {
		return domain.Issue{}, nil, err
	}
	issue, err := doc.issue()
	return issue, doc.TAPDIdentity, err
}

func (r *IssuesRepo) authorizeTAPDProject(ctx context.Context, id string, command issuestore.TAPDCommand, lock bool) (domain.Project, error) {
	var user accountDoc
	accounts := r.db.Collection(accountEntries)
	var err error
	if lock {
		err = accounts.FindOneAndUpdate(ctx, idFilter(command.Actor.ActorUserID), bson.M{"$inc": bson.M{"write_guard": 1}}).Decode(&user)
	} else {
		err = accounts.FindOne(ctx, idFilter(command.Actor.ActorUserID)).Decode(&user)
	}
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (user.ID <= 0 || user.CanonicalLogin != accountstore.CanonicalLogin(command.LoginName)) {
		return domain.Project{}, issuestore.ErrIssueEditForbidden
	}
	if err != nil {
		return domain.Project{}, err
	}
	var doc projectDoc
	if lock {
		doc, err = (&ProjectsRepo{db: r.db}).lockProject(ctx, id, nil)
	} else {
		err = r.db.Collection(projectEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Project{}, apperr.New(apperr.NotFound, "项目不存在")
	}
	if err != nil {
		return domain.Project{}, err
	}
	admin := command.AllowlistedAdmin || domain.IsPlatformAdmin(user.user())
	if doc.ArchivedAtNS != nil || !admin && !doc.membership().HasWritableMember(user.ID) {
		return domain.Project{}, issuestore.ErrIssueEditForbidden
	}
	return doc.fullProject()
}

func (r *IssuesRepo) projectTAPDServer(ctx context.Context, id string) (domain.MCPServerDefinition, error) {
	cursor, err := r.db.Collection(executionMCPServers).Find(ctx, bson.D{}, options.Find().SetProjection(bson.M{"payload": 1}))
	if err != nil {
		return domain.MCPServerDefinition{}, err
	}
	defer cursor.Close(ctx)
	var servers []domain.MCPServerDefinition
	for cursor.Next(ctx) {
		var doc assetDoc
		if err := cursor.Decode(&doc); err != nil {
			return domain.MCPServerDefinition{}, err
		}
		server, err := mcpDefinition(doc)
		if err != nil {
			return domain.MCPServerDefinition{}, err
		}
		if server.Scope == "project" && server.ProjectID == id {
			servers = append(servers, server)
		}
	}
	if err := cursor.Err(); err != nil {
		return domain.MCPServerDefinition{}, err
	}
	if server, ok := tracker.ProjectTAPDServer(id, servers); ok {
		return server, nil
	}
	return domain.MCPServerDefinition{}, apperr.New(apperr.Unavailable, "项目未配置 TAPD MCP")
}

func (r *IssuesRepo) commitTAPDIssue(ctx context.Context, command issuestore.TAPDCommand, read tapdIssueRead, fetched domain.Issue, handlers []string) (domain.Issue, error) {
	project, err := r.authorizeTAPDProject(ctx, read.project.ID, command, true)
	if err != nil {
		return domain.Issue{}, err
	}
	if project.OwnerID != read.owner.ID {
		return domain.Issue{}, apperr.New(apperr.Conflict, "项目 TAPD 配置已变化，请刷新后重试")
	}
	doc, err := readAssetDoc(ctx, r.db.Collection(executionMCPServers), mcpAssetKey(read.server.ID), true)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Issue{}, apperr.New(apperr.Conflict, "项目 TAPD 配置已变化，请刷新后重试")
	}
	if err != nil {
		return domain.Issue{}, err
	}
	server, err := mcpDefinition(doc)
	if err != nil {
		return domain.Issue{}, err
	}
	if !server.UpdatedAt.Equal(read.server.UpdatedAt) || server.Scope != "project" || server.ProjectID != project.ID {
		return domain.Issue{}, apperr.New(apperr.Conflict, "项目 TAPD 配置已变化，请刷新后重试")
	}

	var previous issueDoc
	var current domain.Issue
	var id string
	importing := command.IssueID == ""
	if importing {
		id, current, previous, err = r.findTAPDImport(ctx, read.ref, project)
		if err != nil {
			return domain.Issue{}, err
		}
		if current.ID != "" {
			previous, err = r.lockIssue(ctx, current.ID)
			if err != nil {
				return domain.Issue{}, err
			}
			current, err = previous.issue()
			if err != nil {
				return domain.Issue{}, err
			}
		}
	} else {
		id = command.IssueID
		previous, err = r.lockIssue(ctx, id)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Issue{}, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return domain.Issue{}, err
		}
		current, err = previous.issue()
		if err != nil {
			return domain.Issue{}, err
		}
		ref, err := requireTAPDIdentity(current, previous.TAPDIdentity)
		if current.ProjectID != project.ID || err != nil || ref != read.ref {
			return domain.Issue{}, issuestore.ErrIssueScopeChanged
		}
	}
	if previous.Deleting {
		return domain.Issue{}, issuestore.ErrIssueDeleting
	}

	issue := fetched
	issue.ID = id
	if current.ID != "" {
		issue = current
		issue.ProjectID = project.ID
		issue.Title, issue.Description, issue.Priority = fetched.Title, fetched.Description, fetched.Priority
		external := *fetched.ExternalRef
		if current.ExternalRef != nil {
			external.Imported = current.ExternalRef.Imported
			if current.ExternalRef.SyncedAt.After(read.started) {
				// An overlapping, more recent provider read already won.
				issue.Title, issue.Description, issue.Priority = current.Title, current.Description, current.Priority
				external = *current.ExternalRef
			}
		}
		issue.ExternalRef = &external
	}
	if importing {
		issue.ExternalRef.Imported = true
		if err := r.bindTAPDIntake(ctx, &issue, current, project, command, true); err != nil {
			return domain.Issue{}, err
		}
	}
	if issue.AssigneeUserID == 0 {
		fallback := project.OwnerID
		if importing {
			fallback = command.Actor.ActorUserID
		}
		issue.AssigneeUserID, err = r.tapdAssignee(ctx, handlers, fallback)
		if err != nil {
			return domain.Issue{}, err
		}
	}
	if current.ExternalRef != nil {
		compare := issue
		ref := *issue.ExternalRef
		ref.SyncedAt = current.ExternalRef.SyncedAt
		compare.ExternalRef = &ref
		if previous.TAPDClaim != "" && reflect.DeepEqual(compare, current) {
			return current, nil
		}
	}
	op := command.Actor
	if importing {
		op.Action, op.Detail = "import-tapd", "从 TAPD 导入需求内容"
	} else {
		op.Action, op.Detail = "resync-tapd", "从 TAPD 重新同步需求内容"
	}
	issue.AppendOperation(op)
	// The candidate starts from the locked issue, so preserving the local
	// status here does not undo any changes made while the provider was read.
	return r.saveIssue(ctx, issue, previous, current.ID != "", true)
}
