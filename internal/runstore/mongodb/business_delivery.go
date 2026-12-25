// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// BusinessDeliveryInput reads authorized delivery and execution evidence.
// Explicit project IDs are an upper bound even for a platform administrator.
// Recheck current assignments and domain visibility inside the evidence snapshot.
func (r *DeliveryRepo) BusinessDeliveryInput(ctx context.Context, filter domain.AnalyticsFilter, userID int64, admin bool) (analyticsreport.BusinessDeliveryInput, error) {
	var zero analyticsreport.BusinessDeliveryInput
	ids := slices.Clone(filter.ProjectIDs)
	for _, id := range ids {
		if id == "" || strings.TrimSpace(id) != id {
			return zero, errors.New("invalid business report project scope")
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if filter.ProjectID != "" {
		ids = slices.DeleteFunc(ids, func(id string) bool { return id != filter.ProjectID })
	}
	filter.ProjectIDs = ids
	if len(ids) == 0 {
		filter.ProjectIDs = []string{}
		return r.emptyBusinessDeliveryInput(filter), nil
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (analyticsreport.BusinessDeliveryInput, error) {
		projects, domains, err := r.deliveryScope(ctx, ids, userID, admin)
		if err != nil {
			return zero, err
		}
		return r.readBusinessDeliveryInput(ctx, filter, projects, domains)
	})
}

func (r *DeliveryRepo) emptyBusinessDeliveryInput(filter domain.AnalyticsFilter) analyticsreport.BusinessDeliveryInput {
	in := analyticsreport.BusinessDeliveryInput{Filter: filter, Tracker: &analyticsreport.DeliveryTracker{}, Verified: &analyticsreport.VerifiedDeliveryAttribution{}}
	if r != nil && r.insights != nil {
		in.External = []insightstore.Execution{}
	}
	return in
}

func (r *DeliveryRepo) readBusinessDeliveryInput(ctx context.Context, filter domain.AnalyticsFilter, projects []domain.Project, domains []domain.BusinessDomain) (analyticsreport.BusinessDeliveryInput, error) {
	var zero analyticsreport.BusinessDeliveryInput
	if len(filter.ProjectIDs) == 0 {
		in := r.emptyBusinessDeliveryInput(filter)
		in.Projects, in.Domains = projects, domains
		return in, nil
	}
	if r.reportArchive.projectID != "" && slices.Contains(filter.ProjectIDs, r.reportArchive.projectID) {
		return zero, unavailableBusinessReportHistory()
	}
	var issues []domain.Issue
	issuesRepo := IssuesRepo{db: r.db}
	for batch := range slices.Chunk(filter.ProjectIDs, projectReadBatchSize) {
		rows, err := issuesRepo.ListIssuesForProjects(ctx, batch)
		if err != nil {
			return zero, err
		}
		// An Issue edit can move a source Issue while retaining its delivery
		// fields. Its original identity comes from the verified stage proof.
		for _, issue := range rows {
			if _, imported := r.reportArchive.issueIDs[issue.ID]; imported {
				return zero, unavailableBusinessReportHistory()
			}
		}
		issues = append(issues, rows...)
	}
	in := analyticsreport.BusinessDeliveryInput{Filter: filter, Projects: projects, Domains: domains}
	if r.insights != nil {
		var err error
		in.External, err = r.insights.readInsightExecutions(ctx, filter)
		if err != nil {
			return zero, err
		}
	}
	states, err := r.readBusinessMRDocs(ctx, issues)
	if err != nil {
		return zero, err
	}
	runs := RunsRepo{db: r.db}
	history, err := runs.readBusinessRunEvidence(ctx, filter.ProjectIDs, &filter)
	if err != nil {
		return zero, err
	}
	data := analyticsreport.DeliveryEvidence{Runs: history.runs, Events: history.events, Refs: map[string][]domain.DeliveryMR{}}
	byIssue := make(map[string]domain.Issue, len(issues))
	for _, issue := range issues {
		byIssue[issue.ID] = issue
		lifecycle := domain.Issue{ID: issue.ID, ProjectID: issue.ProjectID, Status: issue.Status, Kind: issue.Kind, Source: issue.Source, CompletedAt: issue.CompletedAt, Operations: issue.Operations}
		lifecycle.Clarification.StartedAt = issue.Clarification.StartedAt
		lifecycle.DeliveryState = issue.DeliveryState
		lifecycle.SetDeliveryMRs(issue.DeliveryMRList())
		data.Issues = append(data.Issues, lifecycle)
	}
	reviews := map[string]businessRunReviews{}
	legacy, unverified, err := r.businessMergeStates(ctx, filter, states, byIssue, reviews, &data)
	if err != nil {
		return zero, err
	}
	for _, run := range data.MergeCandidateRuns(filter) {
		review, err := r.businessRunReview(ctx, reviews, run, byIssue[run.ExecutionContext.IssueID])
		if err != nil {
			return zero, err
		}
		data.Refs[run.ID] = review.mergeLatencyRefs()
	}
	in.Verified, err = r.verifiedAttribution(ctx, filter, issues, history.runs)
	if err != nil {
		return zero, err
	}
	if in.Verified != nil {
		in.Tracker, err = r.businessTracker(ctx, filter, history, byIssue, legacy, reviews, *in.Verified)
		if err != nil {
			return zero, err
		}
		in.Tracker.UnverifiedMergeEvidence = unverified
	}
	in.Evidence = data
	return in, nil
}

// The merge clock counts real host merges, including integration branches.
// Native rows must still match their frozen run and authorized observation.
func (r *DeliveryRepo) businessMergeStates(ctx context.Context, filter domain.AnalyticsFilter, docs []mrDeliveryDoc, issues map[string]domain.Issue, reviews map[string]businessRunReviews, data *analyticsreport.DeliveryEvidence) ([]domain.MRDeliveryState, bool, error) {
	runs := make(map[string]domain.Run, len(data.Runs))
	windowIssues := map[string]bool{}
	for _, run := range data.Runs {
		runs[run.ID] = run
		id := run.ExecutionContext.IssueID
		if issue, found := issues[id]; found && domain.RunProjectID(run, issue.ProjectID) == issue.ProjectID && analyticsreport.RunInWindow(run, filter) {
			windowIssues[id] = true
		}
	}
	var legacy []domain.MRDeliveryState
	unverified := false
	for _, doc := range docs {
		state, err := doc.state()
		if err != nil {
			return nil, false, err
		}
		if doc.RunID == "" {
			legacy = append(legacy, state)
		}
		if domain.IsBaselinePromoteIssueID(state.IssueID) {
			continue
		}
		issue := issues[state.IssueID]
		verified := false
		if doc.RunID == "" {
			if doc.PollVerified {
				ref := domain.DeliveryMR{RepositoryID: doc.RepositoryID, Project: doc.ID.Project, IID: doc.ID.IID, URL: doc.URL}
				_, classification, valid, err := r.issueMRClassification(ctx, issue, ref, false)
				if err != nil {
					return nil, false, err
				}
				verified = valid && classification != "unknown"
			}
			// Raw historical states can affect the in-window tracker even
			// when their merge clock is outside the requested date range.
			if !verified && state.State != "unknown" && windowIssues[issue.ID] {
				unverified = true
			}
		} else if state.State == "merged" {
			if run, found := runs[doc.RunID]; found && doc.PollVerified && run.ExecutionContext.IssueID == issue.ID {
				review, err := r.businessRunReview(ctx, reviews, run, issue)
				if err != nil {
					return nil, false, err
				}
				verified = review.observedMerge(doc)
			}
		}
		if state.State != "merged" {
			continue
		}
		if !verified && (state.MergedAt.IsZero() || businessReportTimeInWindow(state.MergedAt, filter)) {
			unverified = true
		}
		// Retain the compatibility projection for internal comparisons. The
		// published report requires the additional coverage check above.
		if doc.RunID != "" && !verified {
			continue
		}
		data.States = append(data.States, domain.MRDeliveryState{MRProject: state.MRProject, MRIID: state.MRIID, IssueID: state.IssueID, State: state.State, MergedAt: state.MergedAt})
	}
	// A stored issue lock without its source observation must not pass as
	// current verified delivery, even when the merge predates the window.
	for _, issue := range issues {
		if !issue.DeliveryLocked() || issue.ManuallyClosed() || domain.IsBaselinePromoteIssueID(issue.ID) {
			continue
		}
		if len(issue.DeliveryMRList()) == 0 {
			continue
		}
		proof, err := r.confirmedDelivery(ctx, issue)
		if err != nil {
			return nil, false, err
		}
		if !proof.Direct && proof.RunID == "" {
			unverified = true
		}
	}
	return legacy, unverified, nil
}

func businessReportTimeInWindow(at time.Time, filter domain.AnalyticsFilter) bool {
	return (filter.From.IsZero() || !at.Before(filter.From)) && (filter.To.IsZero() || !at.After(filter.To))
}

var errBusinessReportScopeChanged = errors.New("business report project scope changed")

func (r *DeliveryRepo) deliveryScope(ctx context.Context, ids []string, userID int64, admin bool) ([]domain.Project, []domain.BusinessDomain, error) {
	var projects []domain.Project
	var domainIDs []string
	opts := options.Find().SetProjection(bson.M{"_id": 1, "owner_user_id": 1, "business_domain_id": 1, "name": 1})
	for batch := range slices.Chunk(ids, projectReadBatchSize) {
		cursor, err := r.db.Collection(projectEntries).Find(ctx, bson.M{"_id": bson.M{"$in": batch}, "archived_at_ns": nil}, opts)
		if err != nil {
			return nil, nil, err
		}
		var docs []projectDoc
		if err := cursor.All(ctx, &docs); err != nil {
			return nil, nil, err
		}
		if len(docs) != len(batch) {
			return nil, nil, errBusinessReportScopeChanged
		}
		for _, doc := range docs {
			if doc.BusinessDomainID != "" {
				domainIDs = append(domainIDs, doc.BusinessDomainID)
			} else if !admin && (userID <= 0 || doc.OwnerID != userID) {
				return nil, nil, errBusinessReportScopeChanged
			}
			projects = append(projects, domain.Project{ID: doc.ID, Name: doc.Name, BusinessDomainID: doc.BusinessDomainID})
		}
	}
	slices.Sort(domainIDs)
	var domains []domain.BusinessDomain
	for batch := range slices.Chunk(slices.Compact(domainIDs), projectReadBatchSize) {
		cursor, err := r.db.Collection(businessDomainEntries).Find(ctx, idFilter(bson.M{"$in": batch}))
		if err != nil {
			return nil, nil, err
		}
		var docs []businessDomainDoc
		if err := cursor.All(ctx, &docs); err != nil {
			return nil, nil, err
		}
		if !admin && len(docs) != len(batch) {
			return nil, nil, errBusinessReportScopeChanged
		}
		for _, doc := range docs {
			if !admin && (userID <= 0 || !slices.Contains(doc.ViewerIDs, userID) && !slices.Contains(doc.ManagerIDs, userID)) {
				return nil, nil, errBusinessReportScopeChanged
			}
			domains = append(domains, domain.BusinessDomain{ID: doc.ID, Name: doc.Name, Active: doc.Active})
		}
	}
	slices.SortFunc(projects, compareBusinessReportProjects)
	slices.SortFunc(domains, func(a, b domain.BusinessDomain) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return projects, domains, nil
}

// Match the SQL adapter's created_at, id ordering. Only MR-bearing artifacts
// of the in-window candidate runs need their inline or chunked content.
func (r *RunsRepo) businessDeliveryRefs(ctx context.Context, run domain.Run) ([]domain.DeliveryMR, error) {
	cursor, err := r.db.Collection(runEntries).Find(ctx, runKindFilter(run.ID, artifactEntry), options.Find().SetSort(bson.D{{Key: "position", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	count := 0
	for cursor.Next(ctx) {
		var entry runEntry
		if err := cursor.Decode(&entry); err != nil {
			return nil, err
		}
		if entry.Position != int64(count) {
			return nil, errors.New("invalid business report artifact order")
		}
		count++
		artifact, err := decodeArtifact(entry)
		if err != nil {
			return nil, err
		}
		if domain.MRArtifactPriority(artifact.Name, artifact.Path, artifact.NodeID) <= 0 {
			continue
		}
		if err := r.hydrateArtifact(ctx, &artifact); err != nil {
			return nil, err
		}
		if strings.Contains(artifact.Content, "merge_requests/") || strings.Contains(artifact.Content, "/pull/") {
			run.Artifacts = append(run.Artifacts, artifact)
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	if count != run.ArtifactCount {
		return nil, errors.New("incomplete business report artifacts")
	}
	slices.SortFunc(run.Artifacts, func(a, b domain.Artifact) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return domain.ResolveRunDeliveryMRs(run, nil), nil
}
