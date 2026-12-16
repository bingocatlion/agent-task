// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/tracker"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The index admits at most two relevant claims into the transaction.
// Two matches or one ambiguous match cannot grant any project's claim.
func (r *IssuesRepo) findTAPDImport(ctx context.Context, ref tracker.TAPDStoryRef, project domain.Project) (string, domain.Issue, issueDoc, error) {
	var current domain.Issue
	var previous issueDoc
	collection := r.db.Collection(issueEntries)
	opts := options.Find().SetLimit(2).SetProjection(bson.M{"images": 0}).SetHint(tapdIdentityIndex)
	cursor, err := collection.Find(ctx, tapdLookupFilter(ref), opts)
	if err != nil {
		return "", current, previous, err
	}
	var matches []issueDoc
	if err := cursor.All(ctx, &matches); err != nil {
		return "", current, previous, err
	}
	conflict := apperr.New(apperr.Conflict, "该 TAPD 工作项已绑定其他项目或存在不明确的来源")
	switch len(matches) {
	case 0:
		preferred, qualified := tracker.TAPDImportIDs(ref)
		for _, id := range []string{preferred, qualified} {
			err := collection.FindOne(ctx, idFilter(id), options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
			if errors.Is(err, mongo.ErrNoDocuments) {
				return id, current, previous, nil
			}
			if err != nil {
				return "", current, previous, err
			}
		}
		return "", current, previous, apperr.New(apperr.Conflict, "TAPD 工作项的本地编号已被占用")
	case 1:
		previous = matches[0]
	default:
		return "", current, previous, conflict
	}
	identity, ok := previous.TAPDIdentity.ref()
	if !ok || identity != ref || previous.ProjectID != "" && previous.ProjectID != project.ID {
		return "", current, previous, conflict
	}
	if previous.Deleting {
		return "", current, previous, issuestore.ErrIssueDeleting
	}
	current, err = previous.issue()
	if err != nil {
		return "", current, previous, err
	}
	return current.ID, current, previous, nil
}

func (r *IssuesRepo) bindTAPDIntake(ctx context.Context, issue *domain.Issue, previous domain.Issue, project domain.Project, command issuestore.TAPDCommand, lock bool) error {
	repositories := make([]domain.Repository, 0, len(command.RepositoryIDs))
	for _, id := range command.RepositoryIDs {
		repository, err := readRepository(ctx, r.db, id)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && repository.ProjectID != project.ID {
			return apperr.New(apperr.Invalid, "代码仓库必须属于导入项目")
		}
		if err != nil {
			return err
		}
		repositories = append(repositories, repository)
	}
	probe := domain.Issue{RepositoryIDs: command.RepositoryIDs, RepositoryID: command.RepositoryIDs[0], RepositoryBranches: command.RepositoryBranches}
	if command.BaseBranch != nil {
		probe.BaseBranch = *command.BaseBranch
	}
	if err := issuestore.NormalizeRepositoryBranches(&probe, repositories); err != nil {
		return apperr.New(apperr.Invalid, err.Error())
	}
	if command.BaseBranch == nil && command.RepositoryBranches == nil && previous.ID != "" {
		inheritTAPDBranches(&probe, previous, repositories)
		if err := issuestore.NormalizeRepositoryBranches(&probe, repositories); err != nil {
			return apperr.New(apperr.Invalid, err.Error())
		}
	}
	if len(probe.RepositoryBranches) == 0 {
		probe.RepositoryBranches = nil
	}
	issue.RepositoryID, issue.RepositoryIDs = probe.RepositoryID, probe.RepositoryIDs
	issue.BaseBranch, issue.RepositoryBranches = probe.BaseBranch, probe.RepositoryBranches

	if workflowID := strings.TrimSpace(command.WorkflowID); workflowID != "" {
		if err := r.validateTAPDWorkflow(ctx, project.ID, workflowID, lock); err != nil {
			return err
		}
		issue.WorkflowID = workflowID
	}
	issuestore.BindRequirementPlaybook(issue, project)
	if !issue.WithoutSOP() && issue.WorkflowID == "" && project.WorkflowID != "" {
		issuestore.BindDefaultWorkflow(issue, project.WorkflowID, "")
	}
	if command.WorkflowID == "" && issue.WorkflowID != "" && issue.WorkflowID != previous.WorkflowID {
		if err := r.validateTAPDWorkflow(ctx, project.ID, issue.WorkflowID, lock); err != nil {
			return err
		}
	}
	previousRepos := previous.EffectiveRepositoryIDs()
	if len(previousRepos) == 0 && project.DefaultRepositoryID != "" {
		previousRepos = []string{project.DefaultRepositoryID}
	}
	if previous.ID != "" && (previous.ProjectID != project.ID || !slices.Equal(previousRepos, issue.RepositoryIDs) ||
		strings.TrimSpace(previous.BaseBranch) != issue.BaseBranch || !maps.Equal(previous.RepositoryBranches, issue.RepositoryBranches)) {
		issue.Clarification.SessionID, issue.Clarification.SessionUserID = "", 0
	}
	return nil
}

func inheritTAPDBranches(probe *domain.Issue, previous domain.Issue, repositories []domain.Repository) {
	if previous.RepositoryBranches == nil && len(repositories) == 1 {
		if probe.RepositoryID == previous.RepositoryID && !issuestore.SharedRepositoryBranch(previous.BaseBranch, repositories[0]) {
			probe.BaseBranch = previous.BaseBranch
		}
		return
	}
	probe.RepositoryBranches = map[string]string{}
	for _, repository := range repositories {
		if branch := previous.WorkBranchForRepository(repository.ID); branch != "" && !issuestore.SharedRepositoryBranch(branch, repository) {
			probe.RepositoryBranches[repository.ID] = branch
		}
	}
}

func (r *IssuesRepo) validateTAPDWorkflow(ctx context.Context, projectID, workflowID string, lock bool) error {
	workflows := WorkflowsRepo{db: r.db}
	doc, err := workflows.resolveWorkflowDoc(ctx, workflowID)
	if err == nil && lock {
		doc, err = workflows.lockWorkflowDoc(ctx, doc.ID)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return apperr.New(apperr.Invalid, "所选 LOOP 不存在")
	}
	if err != nil {
		return err
	}
	workflow, err := doc.definition()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return apperr.New(apperr.Invalid, "所选 LOOP 不存在")
	}
	if err != nil {
		return err
	}
	if !workflow.Generic && !workflow.Shared && workflow.ProjectID != "" && workflow.ProjectID != projectID {
		return apperr.New(apperr.Invalid, "所选 LOOP 不属于导入项目")
	}
	return nil
}

func (r *IssuesRepo) tapdAssignee(ctx context.Context, names []string, fallback int64) (int64, error) {
	accounts := AccountsRepo{db: r.db}
	for _, name := range names {
		user, found, err := accounts.readIdentity(ctx, accountLoginFilter(name))
		if err != nil || found {
			return user.ID, err
		}
		cursor, err := r.db.Collection(accountEntries).Find(ctx, bson.D{}, options.Find().SetProjection(bson.M{"chinese_name": 1}).SetSort(bson.D{{Key: "_id", Value: 1}}))
		if err != nil {
			return 0, err
		}
		var rows []accountDoc
		if err := cursor.All(ctx, &rows); err != nil {
			return 0, err
		}
		for _, row := range rows {
			if strings.EqualFold(strings.TrimSpace(row.ChineseName), name) {
				return row.ID, nil
			}
		}
	}
	return fallback, nil
}
