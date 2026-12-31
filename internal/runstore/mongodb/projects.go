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

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	projectEntries       = "execution_projects"
	projectCounters      = "execution_project_counters"
	projectReadBatchSize = 500
)

var _ projectstore.Store = (*ProjectsRepo)(nil)

// ProjectsRepo stores execution projects and their access, archive, and
// membership workflows in a MongoDB execution catalog.
type ProjectsRepo struct {
	db *mongo.Database
}

// OpenProjectsRepo audits an installed execution catalog before opening it.
func OpenProjectsRepo(ctx context.Context, db *mongo.Database) (*ProjectsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &ProjectsRepo{db: db}, nil
}

type projectMemberDoc struct {
	UserID int64  `bson:"user_id"`
	Role   string `bson:"role"`
}

type projectDoc struct {
	ID               string             `bson:"_id"`
	OwnerID          int64              `bson:"owner_user_id"`
	Members          []projectMemberDoc `bson:"members"`
	MemberCount      int                `bson:"member_count"`
	Name             string             `bson:"name"`
	BusinessDomainID string             `bson:"business_domain_id"`
	CreatedAtNS      int64              `bson:"created_at_ns"`
	UpdatedAtNS      int64              `bson:"updated_at_ns"`
	ArchivedAtNS     *int64             `bson:"archived_at_ns,omitempty"`
	ArchivedBy       int64              `bson:"archived_by,omitempty"`
	Payload          []byte             `bson:"payload"`
}

func (doc projectDoc) membership() domain.Project {
	project := domain.Project{ID: doc.ID, OwnerID: doc.OwnerID}
	for _, member := range doc.Members {
		project.Members = append(project.Members, domain.ProjectMember{UserID: member.UserID, Role: member.Role})
	}
	return project
}

func (doc projectDoc) fullProject() (domain.Project, error) {
	var project domain.Project
	if err := json.Unmarshal(doc.Payload, &project); err != nil {
		return domain.Project{}, errors.New("invalid stored project settings")
	}
	if project.ID != doc.ID {
		return domain.Project{}, errors.New("inconsistent stored project identity")
	}
	membership := doc.membership()
	project.OwnerID, project.Members = membership.OwnerID, membership.Members
	if project.Members == nil {
		project.Members = []domain.ProjectMember{}
	}
	project.MembersVersion = projectstore.MembersVersion(project.OwnerID, project.Members)
	project.Name, project.BusinessDomainID = doc.Name, doc.BusinessDomainID
	project.ArchivedAt, project.ArchivedBy = timeFromUnixNS(doc.ArchivedAtNS), doc.ArchivedBy
	project.CreatedAt = time.Unix(0, doc.CreatedAtNS).UTC()
	project.UpdatedAt = time.Unix(0, doc.UpdatedAtNS).UTC()
	return project, nil
}

func sortedProjectMembers(members []domain.ProjectMember) ([]projectMemberDoc, error) {
	byUser := make(map[int64]projectMemberDoc, len(members))
	for _, member := range members {
		if member.UserID <= 0 {
			continue
		}
		role, valid := domain.NormalizeProjectMemberRole(member.Role)
		if !valid {
			return nil, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
		}
		byUser[member.UserID] = projectMemberDoc{UserID: member.UserID, Role: role}
	}
	out := make([]projectMemberDoc, 0, len(byUser))
	for _, member := range byUser {
		out = append(out, member)
	}
	slices.SortFunc(out, func(a, b projectMemberDoc) int { return cmp.Compare(a.UserID, b.UserID) })
	return out, nil
}

func (r *ProjectsRepo) Projects() []domain.Project {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "archived_at_ns", Value: nil}}
	opts := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(projectEntries).Find(ctx, filter, opts)
	if err != nil {
		return []domain.Project{}
	}
	defer rows.Close(ctx)
	projects := []domain.Project{}
	for rows.Next(ctx) {
		var doc projectDoc
		if err := rows.Decode(&doc); err != nil {
			continue
		}
		if project, err := doc.fullProject(); err == nil {
			projects = append(projects, project)
		}
	}
	if rows.Err() != nil {
		return []domain.Project{}
	}
	return projects
}

func (r *ProjectsRepo) Project(id string) (domain.Project, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc projectDoc
	if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
		return domain.Project{}, false
	}
	project, err := doc.fullProject()
	return project, err == nil
}

func projectMembershipProjection() bson.D {
	return bson.D{{Key: "_id", Value: 1}, {Key: "owner_user_id", Value: 1}, {Key: "members", Value: 1}}
}

func (r *ProjectsRepo) ProjectMembership(id string) (domain.Project, bool, error) {
	return r.ReadProjectMembership(context.Background(), id)
}

// ReadProjectMembership returns the current projected roster with the caller's deadline.
func (r *ProjectsRepo) ReadProjectMembership(ctx context.Context, id string) (domain.Project, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var doc projectDoc
	opts := options.FindOne().SetProjection(projectMembershipProjection())
	err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(id), opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Project{}, false, nil
	}
	if err != nil {
		return domain.Project{}, false, err
	}
	return doc.membership(), true, nil
}

func (r *ProjectsRepo) ProjectMemberships(ids []string) (map[string]domain.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	out := make(map[string]domain.Project, len(ids))
	opts := options.Find().SetProjection(projectMembershipProjection())
	for batch := range slices.Chunk(ids, projectReadBatchSize) {
		filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: batch}}}}
		rows, err := r.db.Collection(projectEntries).Find(ctx, filter, opts)
		if err != nil {
			return nil, err
		}
		var docs []projectDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		for _, doc := range docs {
			out[doc.ID] = doc.membership()
		}
	}
	return out, nil
}

func (r *ProjectsRepo) ReadableProjectIDs(userID int64) (map[string]bool, error) {
	return r.readableProjectIDs(userID, true)
}

func (r *ProjectsRepo) FixedReadableProjectIDs(userID int64) (map[string]bool, error) {
	return r.readableProjectIDs(userID, false)
}

func (r *ProjectsRepo) readableProjectIDs(userID int64, allowOpen bool) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	open := bson.D{{Key: "owner_user_id", Value: 0}, {Key: "member_count", Value: 0}}
	filter := bson.D{{Key: "archived_at_ns", Value: nil}}
	if userID <= 0 {
		if !allowOpen {
			return map[string]bool{}, nil
		}
		filter = append(filter, open...)
	} else {
		rules := bson.A{bson.D{{Key: "owner_user_id", Value: userID}}, bson.D{{Key: "members.user_id", Value: userID}}}
		if allowOpen {
			rules = append(rules, open)
		}
		filter = append(filter, bson.E{Key: "$or", Value: rules})
	}
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}})
	rows, err := r.db.Collection(projectEntries).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []struct {
		ID string `bson:"_id"`
	}
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(docs))
	for _, doc := range docs {
		out[doc.ID] = true
	}
	return out, nil
}

func (r *ProjectsRepo) PutProject(project domain.Project) error {
	return r.putProject(project, nil)
}

func (r *ProjectsRepo) PutProjectForRepositoryActor(project domain.Project, actor repositorystore.Actor) error {
	return r.putProject(project, &actor)
}

func (r *ProjectsRepo) putProject(project domain.Project, actor *repositorystore.Actor) error {
	if strings.TrimSpace(project.ID) == "" {
		return apperr.New(apperr.Invalid, "项目标识不能为空")
	}
	var members []projectMemberDoc
	if project.Members != nil {
		var err error
		members, err = sortedProjectMembers(project.Members)
		if err != nil {
			return err
		}
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		current, err := r.lockProject(ctx, project.ID, nil)
		exists := err == nil
		if !exists && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		now := time.Now().UnixNano()
		doc := projectDoc{ID: project.ID, OwnerID: max(0, project.OwnerID), Name: project.Name,
			CreatedAtNS: now, UpdatedAtNS: now, Members: members, BusinessDomainID: current.BusinessDomainID}
		settings := project
		settings.SOPDetection, settings.EvolutionBudget = nil, nil
		var prior domain.Project
		if exists {
			prior, err = current.fullProject()
			if err != nil {
				return struct{}{}, err
			}
			if project.Members == nil {
				doc.Members = current.Members
			} else if project.MembersVersion != prior.MembersVersion {
				return struct{}{}, apperr.New(apperr.Conflict, "项目成员已变化，请刷新项目后重试")
			}
			if doc.OwnerID == 0 {
				doc.OwnerID = current.OwnerID
			}
			// Archive/restore and RSI endpoints own their fields. An older
			// settings request cannot revert a newer independent change.
			doc.CreatedAtNS, doc.ArchivedAtNS, doc.ArchivedBy = current.CreatedAtNS, current.ArchivedAtNS, current.ArchivedBy
			settings.SOPDetection, settings.EvolutionBudget = prior.SOPDetection, prior.EvolutionBudget
		}
		settings.DefaultRepositoryID = strings.TrimSpace(settings.DefaultRepositoryID)
		if settings.DefaultRepositoryID != prior.DefaultRepositoryID && actor != nil && exists && !actor.Manages(prior) {
			return struct{}{}, apperr.New(apperr.Forbidden, "项目已归档或当前账户无权设置默认仓库")
		}
		if settings.DefaultRepositoryID != "" && settings.DefaultRepositoryID != prior.DefaultRepositoryID {
			if !exists || current.ArchivedAtNS != nil {
				return struct{}{}, apperr.New(apperr.Invalid, "默认仓库必须属于当前项目")
			}
			repository, err := readRepository(ctx, r.db, settings.DefaultRepositoryID)
			if errors.Is(err, mongo.ErrNoDocuments) || err == nil && repository.ProjectID != project.ID {
				return struct{}{}, apperr.New(apperr.Invalid, "默认仓库必须属于当前项目")
			}
			if err != nil {
				return struct{}{}, err
			}
		}

		if doc.Members == nil {
			doc.Members = []projectMemberDoc{}
		}
		doc.MemberCount = len(doc.Members)
		// Header fields have a single authority. Encoding domain.Project as
		// JSON keeps the deprecated credential fields out of stored settings.
		settings.OwnerID, settings.Members, settings.MembersVersion = 0, nil, ""
		settings.BusinessDomainID, settings.ArchivedAt, settings.ArchivedBy = "", nil, 0
		settings.CreatedAt, settings.UpdatedAt, settings.Restricted = time.Time{}, time.Time{}, false
		doc.Payload, err = json.Marshal(settings)
		if err != nil {
			return struct{}{}, errors.New("cannot encode project settings")
		}
		projects := r.db.Collection(projectEntries)
		if !exists {
			_, err = projects.InsertOne(ctx, doc)
			if mongo.IsDuplicateKeyError(err) {
				return struct{}{}, errWriteRace
			}
			return struct{}{}, err
		}
		_, err = projects.ReplaceOne(ctx, idFilter(doc.ID), doc)
		return struct{}{}, err
	})
	return err
}

func (r *ProjectsRepo) SetProjectArchived(id string, at *time.Time, by int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if at == nil {
		by = 0
	}
	fields := bson.D{
		{Key: "archived_at_ns", Value: timeToUnixNS(at)}, {Key: "archived_by", Value: by},
		{Key: "updated_at_ns", Value: time.Now().UnixNano()},
	}
	result, err := r.db.Collection(projectEntries).UpdateOne(ctx, idFilter(id), bson.D{{Key: "$set", Value: fields}})
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		return apperr.New(apperr.NotFound, "项目不存在")
	}
	return nil
}

func (r *ProjectsRepo) lockProject(ctx context.Context, id string, projection bson.D) (projectDoc, error) {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	opts := options.FindOneAndUpdate()
	if projection != nil {
		opts.SetProjection(projection)
	}
	var doc projectDoc
	err := r.db.Collection(projectEntries).FindOneAndUpdate(ctx, idFilter(id), update, opts).Decode(&doc)
	return doc, err
}

func nextProjectSequence(ctx context.Context, db *mongo.Database, name string) (int64, error) {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "value", Value: int64(1)}}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var counter struct {
		Value int64 `bson:"value"`
	}
	err := db.Collection(projectCounters).FindOneAndUpdate(ctx, idFilter(name), update, opts).Decode(&counter)
	if mongo.IsDuplicateKeyError(err) {
		return 0, errWriteRace
	}
	return counter.Value, err
}
