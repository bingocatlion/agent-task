// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	runAccessIndex             = "execution_run_access"
	runAccessProjectionVersion = 1
)

var _ runstore.AccessReader = (*RunsRepo)(nil)

type runAccessFields struct {
	Kind              string `bson:"kind"`
	IssueID           string `bson:"issue_id"`
	ResponsibleUserID int64  `bson:"responsible_user_id"`
	Version           int    `bson:"version"`
}

func accessFieldsForRun(kind, issueID string, responsibleUserID int64) *runAccessFields {
	return &runAccessFields{Kind: kind, IssueID: strings.TrimSpace(issueID), ResponsibleUserID: responsibleUserID, Version: runAccessProjectionVersion}
}

type runAccessDoc struct {
	ID        string  `bson:"_id"`
	ProjectID *string `bson:"project_id"`
	Fields    struct {
		Kind              *string `bson:"kind"`
		IssueID           *string `bson:"issue_id"`
		ResponsibleUserID *int64  `bson:"responsible_user_id"`
		Version           int     `bson:"version"`
	} `bson:"access"`
}

func (doc runAccessDoc) access() (runstore.Access, string, error) {
	fields := doc.Fields
	if doc.ProjectID == nil || fields.Kind == nil || fields.IssueID == nil || fields.ResponsibleUserID == nil || fields.Version != runAccessProjectionVersion {
		return runstore.Access{}, "", errors.New("invalid MongoDB run access projection")
	}
	projectID := strings.TrimSpace(*doc.ProjectID)
	access := runstore.Access{
		ID: doc.ID, ProjectID: projectID, ResponsibleUserID: *fields.ResponsibleUserID,
		PersonalWorkspace: *fields.Kind == domain.RunKindWorkspace && projectID == "",
	}
	if projectID == "" && !access.PersonalWorkspace {
		return access, *fields.IssueID, nil
	}
	return access, "", nil
}

func runAccessProjection() bson.D {
	return bson.D{
		{Key: "_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "access.kind", Value: 1},
		{Key: "access.issue_id", Value: 1}, {Key: "access.responsible_user_id", Value: 1}, {Key: "access.version", Value: 1},
	}
}

func (r *RunsRepo) RunAccess(id string) (runstore.Access, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc runAccessDoc
	opts := options.FindOne().SetProjection(runAccessProjection()).SetHint(runAccessIndex)
	err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id), opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.Access{}, false, nil
	}
	if err != nil {
		return runstore.Access{}, false, err
	}
	access, legacyIssueID, err := doc.access()
	if err != nil {
		return runstore.Access{}, false, err
	}
	if legacyIssueID == "" {
		return access, true, nil
	}
	// Re-read the run in the issue lookup's snapshot. The scope may have
	// changed since the fast-path read, and the two versions must not mix.
	scopes, err := r.readRunAccesses(ctx, []string{id})
	if err != nil {
		return runstore.Access{}, false, err
	}
	access, found := scopes[id]
	return access, found, nil
}

func (r *RunsRepo) RunAccesses(ids []string) (map[string]runstore.Access, error) {
	return r.readRunAccesses(context.Background(), ids)
}

func (r *RunsRepo) readRunAccesses(ctx context.Context, ids []string) (map[string]runstore.Access, error) {
	if len(ids) == 0 {
		return map[string]runstore.Access{}, nil
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (map[string]runstore.Access, error) {
		out := make(map[string]runstore.Access, len(ids))
		issueByRun := map[string]string{}
		issueIDs := []string{}
		opts := options.Find().SetProjection(runAccessProjection()).SetHint(runAccessIndex)
		for batch := range slices.Chunk(ids, projectReadBatchSize) {
			filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: batch}}}}
			rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
			if err != nil {
				return nil, err
			}
			var docs []runAccessDoc
			if err := rows.All(ctx, &docs); err != nil {
				return nil, err
			}
			for _, doc := range docs {
				access, issueID, err := doc.access()
				if err != nil {
					return nil, err
				}
				out[doc.ID] = access
				if issueID != "" {
					issueByRun[doc.ID] = issueID
					issueIDs = append(issueIDs, issueID)
				}
			}
		}
		projects, err := readIssueProjectIDs(ctx, r.db, issueIDs)
		if err != nil {
			return nil, err
		}
		for runID, issueID := range issueByRun {
			access := out[runID]
			access.ProjectID = strings.TrimSpace(projects[issueID])
			out[runID] = access
		}
		return out, nil
	})
}

func (r *RunsRepo) RunProjectIDs(ids []string) (map[string]string, error) {
	accesses, err := r.RunAccesses(ids)
	if err != nil {
		return nil, err
	}
	projects := make(map[string]string, len(accesses))
	for id, access := range accesses {
		projects[id] = access.ProjectID
	}
	return projects, nil
}

func backfillRunAccess(ctx context.Context, db *mongo.Database) error {
	filter := bson.D{{Key: "access", Value: bson.D{{Key: "$exists", Value: false}}}}
	return backfillProjection(ctx, db.Collection(runSnapshots), filter, func(row projectionRow) (bson.E, error) {
		var src struct {
			ID      string `json:"id"`
			Kind    string `json:"kind"`
			Context struct {
				ProjectID         string `json:"projectId"`
				IssueID           string `json:"issueId"`
				ResponsibleUserID int64  `json:"responsibleUserId"`
			} `json:"executionContext"`
		}
		id, valid := row.ID.(string)
		if err := json.Unmarshal(row.Entry.Payload, &src); err != nil || !valid || id != src.ID ||
			row.ProjectID == nil || *row.ProjectID != src.Context.ProjectID {
			return bson.E{}, errors.New("invalid stored run access source")
		}
		return bson.E{Key: "access", Value: accessFieldsForRun(src.Kind, src.Context.IssueID, src.Context.ResponsibleUserID)}, nil
	})
}
