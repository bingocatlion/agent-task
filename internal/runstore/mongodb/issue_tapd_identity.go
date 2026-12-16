// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/tracker"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	tapdIssueCatalogVersion = 26
	tapdIdentityIndex       = "execution_issue_tapd_identity"
)

// An empty workspace or kind is a scoped ambiguity. It blocks that item
// without choosing a project or preventing any unrelated import.
type tapdIdentity struct {
	ExternalIDs []string `bson:"external_ids"`
	Kind        string   `bson:"kind"`
	Workspace   string   `bson:"workspace"`
}

var tapdNumericIdentity = regexp.MustCompile(`^[0-9]+$`)
var tapdOldIssueID = regexp.MustCompile(`^tapd-(?:([0-9]+)-(story|task|bug)-|(task)-)?([0-9]+)$`)

func requireTAPDIdentity(issue domain.Issue, identity *tapdIdentity) (tracker.TAPDStoryRef, error) {
	if issue.Source != "tapd" || issue.ExternalRef == nil {
		return tracker.TAPDStoryRef{}, apperr.New(apperr.Invalid, "仅 TAPD 来源的需求支持重新同步")
	}
	ref, ok := identity.ref()
	if !ok || strings.TrimSpace(issue.ExternalRef.ExternalID) != ref.StoryID {
		return tracker.TAPDStoryRef{}, apperr.New(apperr.Conflict, "该 TAPD 工作项的原始身份不明确")
	}
	return ref, nil
}

func (id *tapdIdentity) ref() (tracker.TAPDStoryRef, bool) {
	if id == nil || len(id.ExternalIDs) != 1 || id.Workspace == "" || id.Kind == "" {
		return tracker.TAPDStoryRef{}, false
	}
	return tracker.TAPDStoryRef{WorkspaceID: id.Workspace, Kind: id.Kind, StoryID: id.ExternalIDs[0]}, true
}

func tapdClaimKey(ref tracker.TAPDStoryRef) string {
	return ref.WorkspaceID + "/" + ref.Kind + "/" + ref.StoryID
}

func deriveTAPDIdentity(issue domain.Issue, projectWorkspace string) *tapdIdentity {
	if !strings.EqualFold(strings.TrimSpace(issue.Source), "tapd") {
		return nil
	}
	var id tapdIdentity
	var sourceID, url string
	if issue.ExternalRef != nil {
		sourceID = strings.TrimSpace(issue.ExternalRef.ExternalID)
		id.Kind, url = strings.TrimSpace(issue.ExternalRef.ExternalType), strings.TrimSpace(issue.ExternalRef.ExternalURL)
	}
	legacy := tapdOldIssueID.FindStringSubmatch(issue.ID)
	if sourceID == "" && legacy != nil {
		sourceID = legacy[4]
	}
	if tapdNumericIdentity.MatchString(sourceID) {
		id.ExternalIDs = []string{sourceID}
	}
	if link, err := tracker.ParseTAPDStoryURL(url); err == nil {
		id.Workspace = link.WorkspaceID
		if sourceID != link.StoryID {
			id.ExternalIDs = append(id.ExternalIDs, link.StoryID)
			id.Workspace = ""
		}
		if id.Kind == "" {
			id.Kind = link.Kind
		} else if id.Kind != link.Kind {
			id.Kind = ""
		}
	} else if url == "" {
		id.Workspace = strings.TrimSpace(projectWorkspace)
		if legacy != nil {
			if legacy[1] != "" {
				id.Workspace = legacy[1]
			}
			if id.Kind == "" {
				id.Kind = legacy[2] + legacy[3]
				if id.Kind == "" {
					id.Kind = "story"
				}
			}
		}
		if id.Kind == "" && issue.Kind == "bug" {
			id.Kind = "bug"
		}
	}
	if !tapdNumericIdentity.MatchString(id.Workspace) {
		id.Workspace = ""
	}
	if id.Kind != "story" && id.Kind != "task" && id.Kind != "bug" {
		id.Kind = ""
	}
	if len(id.ExternalIDs) == 0 {
		return nil
	}
	return &id
}

// Backfill runs only under the offline v26 catalog operator. It writes a
// projection distinct from the archived payload. An alias never becomes a
// unique winner because it happened to be visited first.
func backfillTAPDIssueIdentities(ctx context.Context, db *mongo.Database) error {
	collection := db.Collection(issueEntries)
	opts := options.Find().SetProjection(bson.M{"payload": 1, "project_id": 1}).
		SetSort(bson.D{{Key: "_id", Value: 1}}).SetBatchSize(projectReadBatchSize)
	cursor, err := collection.Find(ctx, bson.D{}, opts)
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	workspaces := map[string]string{}
	var writes []mongo.WriteModel
	for cursor.Next(ctx) {
		var doc issueDoc
		if err := cursor.Decode(&doc); err != nil {
			return err
		}
		var source struct {
			Source      string
			Kind        string
			ExternalRef json.RawMessage
		}
		var external *domain.ExternalRef
		if json.Unmarshal(doc.Payload, &source) != nil {
			if !tapdOldIssueID.MatchString(doc.ID) {
				continue
			}
			// A damaged reserved TAPD row still prevents a competing claim
			// for its identifiable external ID.
			source.Source = "tapd"
		}
		if !strings.EqualFold(strings.TrimSpace(source.Source), "tapd") {
			continue
		}
		_ = json.Unmarshal(source.ExternalRef, &external)
		workspace, known := workspaces[doc.ProjectID]
		if !known && doc.ProjectID != "" {
			workspace, err = readTAPDProjectWorkspace(ctx, db, doc.ProjectID)
			if err != nil {
				return err
			}
			workspaces[doc.ProjectID] = workspace
		}
		identity := deriveTAPDIdentity(domain.Issue{ID: doc.ID, Source: source.Source, Kind: source.Kind, ExternalRef: external}, workspace)
		if identity == nil {
			continue
		}
		writes = append(writes, mongo.NewUpdateOneModel().SetFilter(idFilter(doc.ID)).SetUpdate(bson.M{"$set": bson.M{"tapd_identity": identity}}))
		if len(writes) >= projectReadBatchSize {
			if _, err := collection.BulkWrite(ctx, writes); err != nil {
				return err
			}
			writes = writes[:0]
		}
	}
	if err := cursor.Err(); err != nil || len(writes) == 0 {
		return err
	}
	_, err = collection.BulkWrite(ctx, writes)
	return err
}

func readTAPDProjectWorkspace(ctx context.Context, db *mongo.Database, id string) (string, error) {
	var doc struct {
		Payload []byte
	}
	err := db.Collection(projectEntries).FindOne(ctx, idFilter(id), options.FindOne().SetProjection(bson.M{"payload": 1})).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var project struct {
		TAPDWorkspaceID string
	}
	// A damaged project catalog cannot identify a workspace. Keep the
	// legacy issue scoped only by the parts of its identity we can prove.
	if json.Unmarshal(doc.Payload, &project) != nil {
		return "", nil
	}
	return project.TAPDWorkspaceID, nil
}

func (r *IssuesRepo) prepareTAPDWriteIdentity(ctx context.Context, doc *issueDoc, issue, previous domain.Issue, fromSync bool) error {
	if !r.tapdIndexed || !strings.EqualFold(issue.Source, "tapd") {
		return nil
	}
	if previous.ID != "" && !fromSync && doc.TAPDIdentity != nil {
		return nil
	}
	workspace, err := readTAPDProjectWorkspace(ctx, r.db, issue.ProjectID)
	if err != nil {
		return err
	}
	identity := deriveTAPDIdentity(issue, workspace)
	if identity == nil {
		return nil
	}
	doc.TAPDIdentity = identity
	if ref, ok := identity.ref(); ok {
		filter := tapdLookupFilter(ref)
		filter = append(filter, bson.E{Key: "_id", Value: bson.M{"$ne": issue.ID}})
		err := r.db.Collection(issueEntries).FindOne(ctx, filter, options.FindOne().SetProjection(bson.M{"_id": 1}).SetHint(tapdIdentityIndex)).Err()
		if err == nil {
			return apperr.New(apperr.Conflict, "该 TAPD 工作项存在其他或不明确的来源绑定")
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		doc.TAPDClaim = tapdClaimKey(ref)
	}
	return nil
}

func tapdLookupFilter(ref tracker.TAPDStoryRef) bson.D {
	return bson.D{
		{Key: "tapd_identity.external_ids", Value: ref.StoryID},
		{Key: "tapd_identity.kind", Value: bson.M{"$in": bson.A{ref.Kind, ""}}},
		{Key: "tapd_identity.workspace", Value: bson.M{"$in": bson.A{ref.WorkspaceID, ""}}},
	}
}
