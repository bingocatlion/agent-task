// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"agentflow/internal/accountstore"
	"agentflow/internal/analyticsreport"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// A stage can identify moved Issues even when their delivery evidence is
// incomplete. Keep those Issues outside native-only reporting until a verified
// historical projection can account for all material delivery evidence.
type businessReportArchive struct {
	projectID string
	issueIDs  map[string]struct{}
}

func (stage mysqlMongoVerifiedStage) businessReportArchive() businessReportArchive {
	if stage.ProjectID == "" {
		return businessReportArchive{}
	}
	history := stage.proof.history
	archive := businessReportArchive{projectID: stage.ProjectID, issueIDs: make(map[string]struct{}, len(history.IssueIDs)+len(stage.proof.anchors)+len(history.MR)+1)}
	if stage.proof.originalIssueID != "" {
		archive.issueIDs[stage.proof.originalIssueID] = struct{}{}
	}
	for _, anchor := range stage.proof.anchors {
		archive.issueIDs[anchor.ID] = struct{}{}
	}
	for _, observation := range history.MR {
		if observation.ProjectID == stage.ProjectID {
			archive.issueIDs[observation.IssueID] = struct{}{}
		}
	}
	for _, issueID := range history.IssueIDs {
		archive.issueIDs[issueID] = struct{}{}
	}
	return archive
}

func unavailableBusinessReportHistory() error {
	return apperr.New(apperr.Unavailable, "业务域报表缺少已验证的迁移历史").
		With("code", "business_report_history_unavailable")
}

// BusinessDomainReport exposes the shared report only when its authorized
// snapshot accounts for every material source used by the response.
func (r *DeliveryRepo) BusinessDomainReport(ctx context.Context, selection string, filter domain.AnalyticsFilter, actor projectstore.BusinessReportActor) (domain.BusinessDomainReport, error) {
	in, err := r.BusinessReportInput(ctx, selection, filter, actor)
	if err != nil {
		return domain.BusinessDomainReport{}, err
	}
	tracker := in.Tracker
	if in.External == nil || in.Verified == nil || tracker == nil ||
		tracker.MissingMRObservations > 0 || tracker.MissingNativeRepositories > 0 ||
		tracker.AttributionDifferences > 0 || tracker.UnverifiedMergeEvidence {
		return domain.BusinessDomainReport{}, apperr.New(apperr.Unavailable, "业务域报表的交付证据尚不完整").
			With("code", "business_report_evidence_unavailable")
	}
	var out domain.BusinessDomainReport
	if err := in.PopulateDelivery(&out); err != nil {
		return domain.BusinessDomainReport{}, err
	}
	return out, nil
}

// BusinessReportInput resolves a named selection and its evidence in one
// primary snapshot. Callers supply an authenticated actor and the date window;
// project IDs and visibility come exclusively from the snapshot.
func (r *DeliveryRepo) BusinessReportInput(ctx context.Context, selection string, filter domain.AnalyticsFilter, actor projectstore.BusinessReportActor) (analyticsreport.BusinessDeliveryInput, error) {
	var zero analyticsreport.BusinessDeliveryInput
	if filter.ProjectID != "" || len(filter.ProjectIDs) > 0 || filter.WorkflowID != "" || filter.UserID != "" || filter.Scope != "" || filter.IssueSource != "" || filter.Origin != "" || filter.RequirementsOnly || filter.IncludeDashboard || filter.IncludeEvolutionReplays {
		return zero, apperr.New(apperr.Invalid, "业务域报表只能按业务域和时间范围查询")
	}
	selection = strings.TrimSpace(selection)
	if selection == "" {
		selection = "all"
	}
	if r == nil || r.insights == nil {
		return zero, apperr.New(apperr.Unavailable, "业务域报表执行数据不可用")
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (analyticsreport.BusinessDeliveryInput, error) {
		projects, domains, err := r.readBusinessReportScope(ctx, selection, actor)
		if err != nil {
			return zero, err
		}
		scope := filter
		scope.ProjectIDs = make([]string, 0, len(projects))
		for _, project := range projects {
			scope.ProjectIDs = append(scope.ProjectIDs, project.ID)
		}
		return r.readBusinessDeliveryInput(ctx, scope, projects, domains)
	})
}

func (r *DeliveryRepo) readBusinessReportScope(ctx context.Context, selection string, actor projectstore.BusinessReportActor) ([]domain.Project, []domain.BusinessDomain, error) {
	admin, err := r.businessReportActorAuthority(ctx, actor)
	if err != nil {
		return nil, nil, err
	}
	denied := apperr.New(apperr.Forbidden, "未授权查看该业务域汇总")
	domains, err := r.readBusinessReportDomains(ctx, selection, actor.UserID, admin)
	if err != nil {
		return nil, nil, err
	}
	if selection != "all" && selection != "unclassified" {
		if len(domains) == 0 {
			return nil, nil, denied
		}
		projects, err := r.readBusinessReportProjects(ctx, bson.D{{Key: "business_domain_id", Value: selection}})
		return projects, domains, err
	}
	if selection == "all" && admin {
		projects, err := r.readBusinessReportProjects(ctx, nil)
		return projects, domains, err
	}
	where := bson.D{{Key: "business_domain_id", Value: bson.M{"$in": bson.A{"", nil}}}}
	if !admin {
		where = append(where, bson.E{Key: "owner_user_id", Value: actor.UserID})
	}
	projects, err := r.readBusinessReportProjects(ctx, where)
	if err != nil {
		return nil, nil, err
	}
	ids := make([]string, 0, len(domains))
	for _, d := range domains {
		ids = append(ids, d.ID)
	}
	for batch := range slices.Chunk(ids, projectReadBatchSize) {
		assigned, err := r.readBusinessReportProjects(ctx, bson.D{{Key: "business_domain_id", Value: bson.M{"$in": batch}}})
		if err != nil {
			return nil, nil, err
		}
		projects = append(projects, assigned...)
	}
	slices.SortFunc(projects, compareBusinessReportProjects)
	return projects, domains, nil
}

func (r *DeliveryRepo) businessReportActorAuthority(ctx context.Context, actor projectstore.BusinessReportActor) (bool, error) {
	denied := apperr.New(apperr.Forbidden, "未授权查看该业务域汇总")
	if actor.UserID <= 0 || accountstore.CanonicalLogin(actor.LoginName) == "" {
		return false, denied
	}
	user, found, err := (&AccountsRepo{db: r.db}).readIdentity(ctx, idFilter(actor.UserID))
	if err != nil {
		return false, err
	}
	if !found || accountstore.CanonicalLogin(user.LoginName) != accountstore.CanonicalLogin(actor.LoginName) {
		return false, denied
	}
	return actor.AllowlistedAdmin || domain.IsPlatformAdmin(user), nil
}

func (r *DeliveryRepo) readBusinessReportDomains(ctx context.Context, selection string, userID int64, admin bool) ([]domain.BusinessDomain, error) {
	where := bson.D{}
	switch selection {
	case "unclassified":
		return nil, nil
	case "all":
		if !admin {
			where = bson.D{{Key: "$or", Value: bson.A{bson.M{"manager_ids": userID}, bson.M{"viewer_ids": userID}}}}
		}
	default:
		where = idFilter(selection)
	}
	opts := options.Find().SetProjection(bson.M{"_id": 1, "name": 1, "active": 1, "manager_ids": 1, "viewer_ids": 1}).
		SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	cursor, err := r.db.Collection(businessDomainEntries).Find(ctx, where, opts)
	if err != nil {
		return nil, err
	}
	var docs []businessDomainDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	if selection != "all" && len(docs) == 0 {
		return nil, apperr.New(apperr.NotFound, "业务域不存在")
	}
	var out []domain.BusinessDomain
	for _, doc := range docs {
		if admin || slices.Contains(doc.ManagerIDs, userID) || slices.Contains(doc.ViewerIDs, userID) {
			out = append(out, domain.BusinessDomain{ID: doc.ID, Name: doc.Name, Active: doc.Active})
		}
	}
	return out, nil
}

func (r *DeliveryRepo) readBusinessReportProjects(ctx context.Context, where bson.D) ([]domain.Project, error) {
	where = append(where, bson.E{Key: "archived_at_ns", Value: nil})
	opts := options.Find().SetProjection(bson.M{"_id": 1, "name": 1, "business_domain_id": 1}).
		SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	cursor, err := r.db.Collection(projectEntries).Find(ctx, where, opts)
	if err != nil {
		return nil, err
	}
	var docs []projectDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	projects := make([]domain.Project, 0, len(docs))
	for _, doc := range docs {
		projects = append(projects, domain.Project{ID: doc.ID, Name: doc.Name, BusinessDomainID: doc.BusinessDomainID})
	}
	return projects, nil
}

func compareBusinessReportProjects(a, b domain.Project) int {
	return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
}
