// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const mrDeliveryStates = "execution_mr_delivery_states"

type DeliveryRepo struct {
	db                               *mongo.Database
	insights                         *InsightsRepo
	businessReportHistoryUnavailable bool
}

var _ deliverystore.Conversation = (*DeliveryRepo)(nil)

// A host project and IID identify the MR globally, even across application projects.
type mrDeliveryDoc struct {
	Integration  deliverystore.Integration   `bson:"integration,omitempty"`
	Mainline     deliverystore.MainlineCheck `bson:"mainline,omitempty"`
	ID           domain.MRDeliveryKey        `bson:"_id"`
	PollVerified bool                        `bson:"poll_verified,omitempty"`
	RunID        string                      `bson:"registration_run,omitempty"`
	WorkBranch   string                      `bson:"registration_branch,omitempty"`
	ProjectID    string                      `bson:"registration_project,omitempty"`
	RepositoryID string                      `bson:"registration_repository,omitempty"`
	IssueID      string                      `bson:"issue_id"`
	URL          string                      `bson:"mr_url"`
	RegisteredBy int64                       `bson:"registered_by"`
	State        string                      `bson:"state"`
	TargetBranch string                      `bson:"target_branch"`
	MergedAtNS   *int64                      `bson:"merged_at_ns,omitempty"`
	CheckedAtNS  *int64                      `bson:"checked_at_ns,omitempty"`
	CreatedAtNS  *int64                      `bson:"created_at_ns,omitempty"`
	UpdatedAtNS  int64                       `bson:"updated_at_ns"`
}

func (d mrDeliveryDoc) state() (domain.MRDeliveryState, error) {
	if strings.TrimSpace(d.ID.Project) == "" || d.ID.IID <= 0 || d.State == "" || d.State != "merged" && d.MergedAtNS != nil {
		return domain.MRDeliveryState{}, errors.New("invalid stored MR delivery state")
	}
	s := domain.MRDeliveryState{MRProject: d.ID.Project, MRIID: d.ID.IID, IssueID: d.IssueID, MRURL: d.URL, RegisteredBy: d.RegisteredBy, State: d.State, TargetBranch: d.TargetBranch, UpdatedAt: time.Unix(0, d.UpdatedAtNS).UTC()}
	if t := timeFromUnixNS(d.MergedAtNS); t != nil {
		s.MergedAt = *t
	}
	if t := timeFromUnixNS(d.CheckedAtNS); t != nil {
		s.CheckedAt = *t
	}
	if t := timeFromUnixNS(d.CreatedAtNS); t != nil {
		s.CreatedAt = *t
	}
	return s, nil
}

func (r *DeliveryRepo) readStates(ctx context.Context, filter bson.D, hint string, issueProjects map[string]string) ([]domain.MRDeliveryState, error) {
	docs, err := r.readMRDocs(ctx, filter, hint, issueProjects)
	if err != nil {
		return nil, err
	}
	return mrStates(docs)
}

func mrStates(docs []mrDeliveryDoc) ([]domain.MRDeliveryState, error) {
	out := make([]domain.MRDeliveryState, 0, len(docs))
	for _, doc := range docs {
		state, err := doc.state()
		if err != nil {
			return nil, err
		}
		out = append(out, state)
	}
	return out, nil
}

func (r *DeliveryRepo) readMRDocs(ctx context.Context, filter bson.D, hint string, issueProjects map[string]string) ([]mrDeliveryDoc, error) {
	rows, err := r.db.Collection(mrDeliveryStates).Find(ctx, filter, options.Find().SetHint(hint))
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	var out []mrDeliveryDoc
	for rows.Next(ctx) {
		var d mrDeliveryDoc
		if err := rows.Decode(&d); err != nil {
			return nil, err
		}
		// Legacy observations without a registration project follow the
		// current Issue. Bound observations must still belong to that project.
		if issueProjects != nil && d.ProjectID != "" && issueProjects[d.IssueID] != d.ProjectID {
			continue
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (r *DeliveryRepo) LookupMRDeliveryStates(ctx context.Context, keys []domain.MRDeliveryKey) (map[domain.MRDeliveryKey]domain.MRDeliveryState, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	out := map[domain.MRDeliveryKey]domain.MRDeliveryState{}
	for batch := range slices.Chunk(keys, projectReadBatchSize) {
		ids := make([]domain.MRDeliveryKey, 0, len(batch))
		for _, k := range batch {
			if k.Project != "" && k.IID > 0 {
				ids = append(ids, k)
			}
		}
		if len(ids) == 0 {
			continue
		}
		states, err := r.readStates(ctx, idFilter(bson.M{"$in": ids}), "_id_", nil)
		if err != nil {
			return nil, err
		}
		for _, s := range states {
			out[domain.MRDeliveryKey{Project: s.MRProject, IID: s.MRIID}] = s
		}
	}
	return out, nil
}

func (r *DeliveryRepo) RegisterConversationMRs(ctx context.Context, projectID, issueID string, mrs []deliverystore.ConversationMR) ([]domain.MRDeliveryKey, error) {
	if len(mrs) == 0 {
		return nil, nil
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.MRDeliveryKey, error) {
		issues := IssuesRepo{db: r.db}
		old, err := issues.lockIssue(ctx, issueID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return nil, err
		}
		if old.ProjectID != projectID {
			return nil, issuestore.ErrIssueScopeChanged
		}
		if old.Deleting {
			return nil, issuestore.ErrIssueDeleting
		}
		issue, err := old.issue()
		if err != nil {
			return nil, err
		}
		seen := map[domain.MRDeliveryKey]bool{}
		var registered []domain.MRDeliveryKey
		list := issue.DeliveryMRList()
		for _, mr := range mrs {
			key := domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID}
			if seen[key] {
				continue
			}
			seen[key] = true
			if strings.TrimSpace(key.Project) == "" || key.IID <= 0 || strings.TrimSpace(mr.URL) == "" {
				return nil, errors.New("invalid conversation MR")
			}
			linked, fresh, err := r.claimConversationMR(ctx, projectID, issueID, key, mr)
			if err != nil {
				return nil, err
			}
			if !linked {
				continue
			}
			if !issue.HasDeliveryMR(mr.URL) {
				list = append(list, mr.DeliveryMR)
			} else if !fresh {
				continue
			}
			if mr.RepositoryID != "" && !slices.Contains(issue.RepositoryIDs, mr.RepositoryID) {
				issue.RepositoryIDs = append(issue.RepositoryIDs, mr.RepositoryID)
			}
			registered = append(registered, key)
		}
		if len(registered) == 0 {
			return nil, nil
		}
		issue.SetDeliveryMRs(list)
		if issue.RepositoryID == "" && len(issue.RepositoryIDs) > 0 {
			issue.RepositoryID = issue.RepositoryIDs[0]
		}
		if !issue.Completed() && !strings.EqualFold(issue.Status, "in_review") {
			issue.Status = "in_review"
		}
		_, err = issues.saveIssue(ctx, issue, old, true, false)
		return registered, err
	})
}

func (r *DeliveryRepo) claimConversationMR(ctx context.Context, projectID, issueID string, key domain.MRDeliveryKey, mr deliverystore.ConversationMR) (bool, bool, error) {
	col := r.db.Collection(mrDeliveryStates)
	var d mrDeliveryDoc
	err := col.FindOne(ctx, idFilter(key)).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// Registration does not establish the host creation time.
		d = mrDeliveryDoc{ID: key, ProjectID: projectID, RepositoryID: mr.RepositoryID, IssueID: issueID, URL: mr.URL, RegisteredBy: max(0, mr.RegisteredBy), State: "unknown", UpdatedAtNS: time.Now().UnixNano()}
		_, err = col.InsertOne(ctx, d)
		// A different Issue may have committed the first claim since our snapshot.
		if mongo.IsDuplicateKeyError(err) {
			return false, false, errWriteRace
		}
		return true, true, err
	}
	if err != nil {
		return false, false, err
	}
	if _, err := d.state(); err != nil {
		return false, false, err
	}
	fresh := strings.TrimSpace(d.IssueID) == ""
	if !fresh && d.IssueID != issueID {
		return false, false, nil
	}
	fields := bson.D{}
	if fresh || d.URL != mr.URL {
		fields = append(fields, bson.E{Key: "issue_id", Value: issueID}, bson.E{Key: "mr_url", Value: mr.URL}, bson.E{Key: "updated_at_ns", Value: time.Now().UnixNano()})
	}
	if d.RegisteredBy == 0 && mr.RegisteredBy > 0 {
		if fresh {
			fields = append(fields, bson.E{Key: "registration_project", Value: projectID}, bson.E{Key: "registration_repository", Value: mr.RepositoryID})
		}
		fields = append(fields, bson.E{Key: "registered_by", Value: mr.RegisteredBy})
	}
	if len(fields) > 0 {
		_, err = col.UpdateOne(ctx, idFilter(key), setFields(fields))
	}
	return true, fresh, err
}

// RecordMRState persists the raw host observation only. Issue delivery decisions
// and branch classification belong to the tracker reconciliation workflow.
func (r *DeliveryRepo) RecordMRState(ctx context.Context, key domain.MRDeliveryKey, state, target string, mergedAt, checkedAt time.Time) error {
	return r.recordMRState(ctx, key, state, target, mergedAt, checkedAt, false, deliverystore.Integration{})
}

// Only a current, authorized provider poll is eligible to finalize an Issue.
// A subsequent raw import invalidates the previous verification.
func (r *DeliveryRepo) recordMRState(ctx context.Context, key domain.MRDeliveryKey, state, target string, mergedAt, checkedAt time.Time, verified bool, integration deliverystore.Integration) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if key.Project == "" || key.IID <= 0 {
		return errors.New("invalid MR key")
	}
	state = strings.TrimSpace(state)
	if state == "" {
		state = "unknown"
	}
	now := time.Now().UTC()
	if checkedAt.IsZero() {
		checkedAt = now
	}
	fields := bson.D{{Key: "poll_verified", Value: verified}, {Key: "state", Value: state}, {Key: "target_branch", Value: domain.NormalizeBranchName(target)}, {Key: "checked_at_ns", Value: checkedAt.UnixNano()}, {Key: "updated_at_ns", Value: now.UnixNano()}}
	fields = append(fields, bson.E{Key: "integration", Value: integration}, bson.E{Key: "mainline", Value: nil}, bson.E{Key: "last_landing", Value: nil})
	update := setFields(fields)
	if state != "merged" {
		update = append(update, bson.E{Key: "$unset", Value: bson.M{"merged_at_ns": ""}})
	} else if !mergedAt.IsZero() {
		update = setFields(append(fields, bson.E{Key: "merged_at_ns", Value: mergedAt.UnixNano()}))
	}
	// Compare and mutate atomically so that a late poll cannot undo a reopen.
	filter := append(idFilter(key), bson.E{Key: "$or", Value: bson.A{
		bson.M{"checked_at_ns": nil},
		bson.M{"checked_at_ns": bson.M{"$lt": checkedAt.UnixNano()}},
	}})
	_, err := r.db.Collection(mrDeliveryStates).UpdateOne(ctx, filter, update)
	return err
}

// BusinessMREvidence joins the current Issue scope and host observations in
// one snapshot. No project selection grants no access.
func (r *DeliveryRepo) BusinessMREvidence(ctx context.Context, projectIDs []string) ([]domain.MRDeliveryState, error) {
	if len(projectIDs) == 0 {
		return []domain.MRDeliveryState{}, nil
	}
	for _, id := range projectIDs {
		if id == "" || strings.TrimSpace(id) != id {
			return nil, errors.New("invalid business report project scope")
		}
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.MRDeliveryState, error) {
		issues, err := (&IssuesRepo{db: r.db}).ListIssuesForProjects(ctx, projectIDs)
		if err != nil {
			return nil, err
		}
		docs, err := r.readBusinessMRDocs(ctx, issues)
		if err != nil {
			return nil, err
		}
		return mrStates(docs)
	})
}

func (r *DeliveryRepo) readBusinessMRDocs(ctx context.Context, issues []domain.Issue) ([]mrDeliveryDoc, error) {
	var out []mrDeliveryDoc
	for batch := range slices.Chunk(issues, projectReadBatchSize) {
		ids := make([]string, len(batch))
		issueProjects := make(map[string]string, len(batch))
		for i, issue := range batch {
			if strings.TrimSpace(issue.ID) == "" {
				return nil, errors.New("invalid business report issue ID")
			}
			ids[i] = issue.ID
			issueProjects[issue.ID] = issue.ProjectID
		}
		rows, err := r.readMRDocs(ctx, bson.D{{Key: "issue_id", Value: bson.M{"$in": ids}}}, "execution_mr_delivery_issue", issueProjects)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	slices.SortFunc(out, func(a, b mrDeliveryDoc) int {
		return cmp.Or(cmp.Compare(a.IssueID, b.IssueID), cmp.Compare(a.ID.Project, b.ID.Project), cmp.Compare(a.ID.IID, b.ID.IID))
	})
	return out, nil
}
