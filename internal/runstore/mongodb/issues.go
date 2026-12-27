// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	issueEntries    = "execution_issues"
	issueCounters   = "execution_issue_counters"
	issueScopeIndex = "execution_issue_project_scope"
)

var _ issuestore.ProjectScopedLister = (*IssuesRepo)(nil)
var _ issuestore.ContentStore = (*IssuesRepo)(nil)
var _ issuestore.ScopedContentStore = (*IssuesRepo)(nil)

// IssuesRepo holds issue records, project scope, comments, and attachments.
type IssuesRepo struct {
	db          *mongo.Database
	tapdIndexed bool
}

func OpenIssuesRepo(ctx context.Context, db *mongo.Database) (*IssuesRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &IssuesRepo{db: db, tapdIndexed: true}, nil
}

type issueDoc struct {
	ID               string          `bson:"_id"`
	ProjectID        string          `bson:"project_id"`
	Number           int             `bson:"number"`
	AssigneeUserID   int64           `bson:"assignee_user_id"`
	Payload          []byte          `bson:"payload"`
	Images           []issueImageDoc `bson:"images,omitempty"`
	Deleting         bool            `bson:"deleting,omitempty"`
	DispatchSequence int64           `bson:"dispatch_sequence,omitempty"`
	TAPDIdentity     *tapdIdentity   `bson:"tapd_identity,omitempty"`
	TAPDClaim        string          `bson:"tapd_claim,omitempty"`
}

func (doc issueDoc) issue() (domain.Issue, error) {
	var issue domain.Issue
	if err := json.Unmarshal(doc.Payload, &issue); err != nil {
		return domain.Issue{}, errors.New("invalid stored issue payload")
	}
	if issue.ID != doc.ID || issue.ProjectID != doc.ProjectID || issue.Number != doc.Number {
		return domain.Issue{}, errors.New("inconsistent stored issue scope")
	}
	issue.AssigneeUserID = doc.AssigneeUserID
	return issue, nil
}

func (r *IssuesRepo) Issues() []domain.Issue {
	// Legacy callers have no error channel and historically skip malformed rows.
	issues, err := r.listIssues(context.Background(), nil, true)
	if err != nil {
		return []domain.Issue{}
	}
	return issues
}

// ListIssuesForProjects keeps pending deletions visible until cleanup removes
// the issue so the HTTP list can display its deletion state.
func (r *IssuesRepo) ListIssuesForProjects(ctx context.Context, projects []string) ([]domain.Issue, error) {
	return r.listIssues(ctx, projects, false)
}

func (r *IssuesRepo) listIssues(ctx context.Context, projects []string, skipMalformed bool) ([]domain.Issue, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{}
	opts := options.Find().SetProjection(bson.D{{Key: "images", Value: 0}})
	if projects != nil {
		if len(projects) == 0 {
			return []domain.Issue{}, nil
		}
		filter = bson.D{{Key: "project_id", Value: bson.D{{Key: "$in", Value: projects}}}}
		opts.SetHint("execution_issue_project_number")
	}
	rows, err := r.db.Collection(issueEntries).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	issues := make([]domain.Issue, 0)
	for rows.Next(ctx) {
		var doc issueDoc
		if err := rows.Decode(&doc); err != nil {
			if skipMalformed {
				continue
			}
			return nil, err
		}
		issue, err := doc.issue()
		if err != nil {
			if skipMalformed {
				continue
			}
			return nil, err
		}
		issues = append(issues, issue)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(issues, func(a, b domain.Issue) int {
		if byProject := cmp.Compare(a.ProjectID, b.ProjectID); byProject != 0 {
			return byProject
		}
		if byNumber := cmp.Compare(b.Number, a.Number); byNumber != 0 {
			return byNumber
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return issues, nil
}

func (r *IssuesRepo) Issue(id string) (domain.Issue, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc issueDoc
	if err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
		return domain.Issue{}, false
	}
	issue, err := doc.issue()
	return issue, err == nil
}

func (r *IssuesRepo) IssueProjectID(id string) (string, error) {
	projects, err := r.IssueProjectIDs([]string{id})
	return projects[id], err
}

func (r *IssuesRepo) IssueProjectIDs(ids []string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return readIssueProjectIDs(ctx, r.db, ids)
}

func readIssueProjectIDs(ctx context.Context, db *mongo.Database, ids []string) (map[string]string, error) {
	projects := make(map[string]string, len(ids))
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "project_id", Value: 1}}).SetHint(issueScopeIndex)
	for batch := range slices.Chunk(ids, projectReadBatchSize) {
		filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: batch}}}}
		rows, err := db.Collection(issueEntries).Find(ctx, filter, opts)
		if err != nil {
			return nil, err
		}
		var scopes []struct {
			ID        string  `bson:"_id"`
			ProjectID *string `bson:"project_id"`
		}
		if err := rows.All(ctx, &scopes); err != nil {
			return nil, err
		}
		for _, scope := range scopes {
			if scope.ProjectID == nil {
				return nil, errors.New("invalid MongoDB issue scope projection")
			}
			projects[scope.ID] = *scope.ProjectID
		}
	}
	return projects, nil
}

func (r *IssuesRepo) PutIssue(issue domain.Issue) error {
	return r.putIssue(issue, false)
}

func (r *IssuesRepo) PutSyncedIssue(issue domain.Issue) error {
	return r.putIssue(issue, true)
}

func (r *IssuesRepo) PutIssueForScope(ctx context.Context, issue domain.Issue, projectID string, exists bool) error {
	if strings.TrimSpace(issue.ID) == "" {
		return errors.New("issue id is required")
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		old, err := r.lockIssue(ctx, issue.ID)
		switch {
		case errors.Is(err, mongo.ErrNoDocuments) && exists:
			return domain.Issue{}, issuestore.ErrIssueNotFound
		case err != nil && !errors.Is(err, mongo.ErrNoDocuments):
			return domain.Issue{}, err
		case err == nil && (!exists || old.ProjectID != projectID):
			return domain.Issue{}, issuestore.ErrIssueScopeChanged
		}
		return r.saveIssue(ctx, issue, old, exists, false)
	})
	return err
}

func (r *IssuesRepo) putIssue(issue domain.Issue, fromSync bool) error {
	if strings.TrimSpace(issue.ID) == "" {
		return errors.New("issue id is required")
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		old, err := r.lockIssue(ctx, issue.ID)
		exists := err == nil
		if !exists && !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Issue{}, err
		}
		return r.saveIssue(ctx, issue, old, exists, fromSync)
	})
	return err
}

func (r *IssuesRepo) PatchIssue(id string, patch func(*domain.Issue) error) (domain.Issue, error) {
	id = strings.TrimSpace(id)
	if id == "" || patch == nil {
		return domain.Issue{}, errors.New("issue id and patch function are required")
	}
	var proposed domain.Issue
	stored, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		proposed = domain.Issue{}
		old, err := r.lockIssue(ctx, id)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Issue{}, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return domain.Issue{}, err
		}
		// Read a separate copy so edits to slices or maps in the callback
		// cannot accidentally modify the comparison snapshot.
		proposed, err = old.issue()
		if err != nil {
			return domain.Issue{}, err
		}
		if err := patch(&proposed); err != nil {
			return domain.Issue{}, err
		}
		if proposed.ID != id {
			return domain.Issue{}, errors.New("issue patch cannot change ID")
		}
		return r.saveIssue(ctx, proposed, old, true, false)
	})
	if err != nil {
		return proposed, err
	}
	return stored, nil
}

func (r *IssuesRepo) lockIssue(ctx context.Context, id string) (issueDoc, error) {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	var doc issueDoc
	err := r.db.Collection(issueEntries).FindOneAndUpdate(ctx, idFilter(id), update).Decode(&doc)
	return doc, err
}

func (r *IssuesRepo) saveIssue(ctx context.Context, issue domain.Issue, previous issueDoc, exists, fromSync bool) (domain.Issue, error) {
	var old domain.Issue
	var err error
	if exists {
		if previous.Deleting {
			return domain.Issue{}, issuestore.ErrIssueDeleting
		}
		old, err = previous.issue()
		if err != nil {
			return domain.Issue{}, err
		}
	} else {
		err = r.db.Collection(issueDeletionCommands).FindOne(ctx, idFilter(issue.ID),
			options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if err == nil {
			return domain.Issue{}, issuestore.ErrIssueDeleting
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Issue{}, err
		}
	}
	clarification := issue.Clarification
	issue, err = issuestore.PrepareIssueForSave(issue, old, exists, fromSync, time.Now().UTC())
	if err != nil {
		return domain.Issue{}, err
	}
	if fromSync {
		// Native TAPD writes start from the locked issue. A reimport can
		// deliberately reset the code session after a checkout change.
		issue.Clarification.SessionID = clarification.SessionID
		issue.Clarification.SessionUserID = clarification.SessionUserID
	}
	projectWorkflow := ""
	if issue.AssigneeUserID == 0 || (!issue.WithoutSOP() && issue.WorkflowID == "") {
		owner, workflow, err := r.issueProjectDefaults(ctx, issue.ProjectID)
		if err != nil {
			return domain.Issue{}, err
		}
		if issue.AssigneeUserID == 0 {
			issue.AssigneeUserID = owner
		}
		projectWorkflow = workflow
	}
	if !issue.WithoutSOP() {
		issuestore.BindDefaultWorkflow(&issue, projectWorkflow, "")
	}
	if err := r.fenceNewWorkflowBindings(ctx, issue, old); err != nil {
		return domain.Issue{}, err
	}
	if (!exists && issue.Number == 0) || (issue.Number > 0 && (!exists || issue.ProjectID != old.ProjectID || issue.Number != old.Number)) {
		issue.Number, err = r.reserveIssueNumber(ctx, issue.ProjectID, issue.Number)
		if err != nil {
			return domain.Issue{}, err
		}
	}
	issue.AssigneeUserID = max(0, issue.AssigneeUserID)
	doc := issueDoc{ID: issue.ID, ProjectID: issue.ProjectID, Number: issue.Number, AssigneeUserID: issue.AssigneeUserID,
		Images: previous.Images, DispatchSequence: previous.DispatchSequence, TAPDIdentity: previous.TAPDIdentity, TAPDClaim: previous.TAPDClaim}
	if err := r.prepareTAPDWriteIdentity(ctx, &doc, issue, old, fromSync); err != nil {
		return domain.Issue{}, err
	}
	doc.Payload, err = json.Marshal(issue)
	if err != nil {
		return domain.Issue{}, errors.New("cannot encode issue payload")
	}
	issues := r.db.Collection(issueEntries)
	if exists {
		_, err = issues.ReplaceOne(ctx, idFilter(issue.ID), doc)
	} else {
		_, err = issues.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			err = errWriteRace
		}
	}
	return issue, err
}

func (r *IssuesRepo) ResponsibleUser(issue domain.Issue) (domain.User, error) {
	userID := issue.AssigneeUserID
	if userID == 0 {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		var err error
		userID, _, err = r.issueProjectDefaults(ctx, issue.ProjectID)
		if err != nil {
			return domain.User{}, err
		}
		if userID <= 0 {
			return domain.User{}, errors.New("项目未配置 Owner，需求也未配置责任人")
		}
	}
	accounts := AccountsRepo{db: r.db}
	user, found, err := accounts.Identity(userID)
	if err != nil {
		return domain.User{}, err
	}
	if !found {
		return domain.User{}, errors.New("需求责任人或项目 Owner 未关联有效用户")
	}
	return user, nil
}

func (r *IssuesRepo) issueProjectDefaults(ctx context.Context, id string) (owner int64, workflow string, err error) {
	if strings.TrimSpace(id) == "" {
		return 0, "", nil
	}
	var settings struct {
		OwnerID int64  `bson:"owner_user_id"`
		Payload []byte `bson:"payload"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "owner_user_id", Value: 1}, {Key: "payload", Value: 1}})
	err = r.db.Collection(projectEntries).FindOne(ctx, idFilter(id), opts).Decode(&settings)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	var body struct {
		WorkflowID string `json:"workflowId"`
	}
	if err := json.Unmarshal(settings.Payload, &body); err != nil {
		return 0, "", errors.New("invalid stored project workflow settings")
	}
	return settings.OwnerID, body.WorkflowID, nil
}

func (r *IssuesRepo) reserveIssueNumber(ctx context.Context, projectID string, number int) (int, error) {
	op := "$max"
	value := number
	if number == 0 {
		op, value = "$inc", 1
	}
	update := bson.D{{Key: op, Value: bson.D{{Key: "value", Value: value}}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var counter struct {
		Value int `bson:"value"`
	}
	err := r.db.Collection(issueCounters).FindOneAndUpdate(ctx, idFilter(projectID), update, opts).Decode(&counter)
	if mongo.IsDuplicateKeyError(err) {
		return 0, errWriteRace
	}
	if number == 0 {
		number = counter.Value
	}
	return number, err
}
