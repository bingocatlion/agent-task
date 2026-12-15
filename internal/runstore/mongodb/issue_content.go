// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const issueComments = "execution_issue_comments"

type issueImageDoc struct {
	ID        string       `bson:"id"`
	Name      string       `bson:"name"`
	MediaType string       `bson:"media_type"`
	File      assetFileRef `bson:"file"`
}

type issueCommentDoc struct {
	ID          string `bson:"_id"`
	IssueID     string `bson:"issue_id"`
	CreatedAtNS int64  `bson:"created_at_ns"`
	Payload     []byte `bson:"payload"`
}

func (r *IssuesRepo) CreateIssueWithImages(issue domain.Issue, images []issuestore.Image) error {
	if strings.TrimSpace(issue.ID) == "" {
		return errors.New("issue id is required")
	}
	if len(images) > issuestore.MaxIssueImages {
		return errors.New("too many issue images")
	}
	var source []assetstore.FileInput
	seen := make(map[string]bool, len(images))
	for pos, image := range images {
		if image.ID == "" || seen[image.ID] || len([]rune(image.Name)) > 255 {
			return errors.New("invalid or duplicate issue image")
		}
		seen[image.ID] = true
		switch image.MediaType {
		case "image/png", "image/jpeg", "image/webp", "image/gif":
			if http.DetectContentType(image.Data) != image.MediaType {
				return errors.New("issue image content type does not match its bytes")
			}
		default:
			return errors.New("invalid issue image content type")
		}
		// The storage path is the order in this issue, independent of
		// user-provided names and opaque attachment IDs.
		source = append(source, assetstore.FileInput{Path: fmt.Sprintf("%02d", pos), Content: image.Data})
	}
	create := func(ctx context.Context, refs []assetFileRef) error {
		if _, err := r.lockIssue(ctx, issue.ID); err == nil {
			return apperr.New(apperr.Conflict, "issue already exists")
		} else if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		content := make([]issueImageDoc, len(images))
		for i, image := range images {
			content[i] = issueImageDoc{ID: image.ID, Name: image.Name, MediaType: image.MediaType, File: refs[i]}
		}
		_, err := r.saveIssue(ctx, issue, issueDoc{Images: content}, false, false)
		return err
	}
	if len(source) == 0 {
		_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
			return struct{}{}, create(ctx, nil)
		})
		return err
	}
	files := AssetsRepo{db: r.db}
	return files.withStagedAssetFiles(source, assetFileLimits{
		fileBytes: issuestore.MaxIssueImageBytes, totalBytes: issuestore.MaxIssueImagesBytes, count: issuestore.MaxIssueImages,
	}, create)
}

func (r *IssuesRepo) issueContentHeader(ctx context.Context, id string, projectID *string) (issueDoc, error) {
	var doc issueDoc
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "project_id", Value: 1}, {Key: "images", Value: 1}})
	err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(id), projection).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return issueDoc{}, issuestore.ErrIssueNotFound
	}
	if err != nil {
		return issueDoc{}, err
	}
	if projectID != nil && doc.ProjectID != *projectID {
		return issueDoc{}, issuestore.ErrIssueScopeChanged
	}
	return doc, nil
}

func issueImageMetadata(images []issueImageDoc) []issuestore.Image {
	out := make([]issuestore.Image, 0, len(images))
	for _, image := range images {
		out = append(out, issuestore.Image{ID: image.ID, Name: image.Name})
	}
	return out
}

func (r *IssuesRepo) IssueImages(id string) ([]issuestore.Image, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := r.issueContentHeader(ctx, id, nil)
	if errors.Is(err, issuestore.ErrIssueNotFound) {
		return []issuestore.Image{}, nil
	}
	if err != nil {
		return nil, err
	}
	return issueImageMetadata(doc.Images), nil
}

func (r *IssuesRepo) IssueImage(id, imageID string) (issuestore.Image, error) {
	return r.issueImage(context.Background(), id, nil, imageID)
}

func (r *IssuesRepo) IssueImageForScope(ctx context.Context, id, projectID, imageID string) (issuestore.Image, error) {
	return r.issueImage(ctx, id, &projectID, imageID)
}

func (r *IssuesRepo) issueImage(ctx context.Context, id string, projectID *string, imageID string) (issuestore.Image, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.Image, error) {
		doc, err := r.issueContentHeader(ctx, id, projectID)
		if errors.Is(err, issuestore.ErrIssueNotFound) {
			return issuestore.Image{}, issuestore.ErrImageNotFound
		}
		if err != nil {
			return issuestore.Image{}, err
		}
		i := slices.IndexFunc(doc.Images, func(image issueImageDoc) bool { return image.ID == imageID })
		if i < 0 {
			return issuestore.Image{}, issuestore.ErrImageNotFound
		}
		image := doc.Images[i]
		files := AssetsRepo{db: r.db}
		data, err := files.readAssetFile(ctx, image.File)
		if err != nil {
			return issuestore.Image{}, err
		}
		return issuestore.Image{ID: image.ID, Name: image.Name, MediaType: image.MediaType, Data: data}, nil
	})
}

func (r *IssuesRepo) IssueContentForScope(ctx context.Context, id, projectID string) ([]issuestore.Image, []domain.IssueComment, error) {
	type content struct {
		images   []issuestore.Image
		comments []domain.IssueComment
	}
	current, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (content, error) {
		doc, err := r.issueContentHeader(ctx, id, &projectID)
		if err != nil {
			return content{}, err
		}
		comments, err := r.readIssueComments(ctx, id)
		if err != nil {
			return content{}, err
		}
		return content{images: issueImageMetadata(doc.Images), comments: comments}, nil
	})
	return current.images, current.comments, err
}

func (r *IssuesRepo) Comments(id string) []domain.IssueComment {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	comments, err := r.readIssueComments(ctx, id)
	if err != nil {
		return []domain.IssueComment{}
	}
	return comments
}

func (r *IssuesRepo) readIssueComments(ctx context.Context, id string) ([]domain.IssueComment, error) {
	filter := bson.D{{Key: "issue_id", Value: id}}
	order := options.Find().SetSort(bson.D{{Key: "created_at_ns", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(issueComments).Find(ctx, filter, order)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	out := make([]domain.IssueComment, 0)
	for rows.Next(ctx) {
		var row issueCommentDoc
		if err := rows.Decode(&row); err != nil {
			return nil, err
		}
		var comment domain.IssueComment
		if err := json.Unmarshal(row.Payload, &comment); err != nil || comment.ID != row.ID || comment.IssueID != id {
			return nil, errors.New("invalid stored issue comment")
		}
		comment.CreatedAt = time.Unix(0, row.CreatedAtNS).UTC()
		out = append(out, comment)
	}
	return out, rows.Err()
}

func (r *IssuesRepo) PutComment(comment domain.IssueComment) error {
	return r.putComment(context.Background(), comment, nil)
}

func (r *IssuesRepo) PutCommentForScope(ctx context.Context, comment domain.IssueComment, projectID string) error {
	return r.putComment(ctx, comment, &projectID)
}

func (r *IssuesRepo) putComment(ctx context.Context, comment domain.IssueComment, projectID *string) error {
	if strings.TrimSpace(comment.ID) == "" || strings.TrimSpace(comment.IssueID) == "" {
		return errors.New("issue and comment IDs are required")
	}
	comment.CreatedAt = time.Now().UTC()
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		issue, err := r.lockIssue(ctx, comment.IssueID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return struct{}{}, err
		}
		if projectID != nil && issue.ProjectID != *projectID {
			return struct{}{}, issuestore.ErrIssueScopeChanged
		}
		if issue.Deleting {
			return struct{}{}, issuestore.ErrIssueDeleting
		}
		payload, err := json.Marshal(comment)
		if err != nil {
			return struct{}{}, err
		}
		row := issueCommentDoc{ID: comment.ID, IssueID: issue.ID, CreatedAtNS: comment.CreatedAt.UnixNano(), Payload: payload}
		filter := append(idFilter(comment.ID), bson.E{Key: "issue_id", Value: issue.ID})
		_, err = r.db.Collection(issueComments).ReplaceOne(ctx, filter, row, options.Replace().SetUpsert(true))
		if mongo.IsDuplicateKeyError(err) {
			return struct{}{}, apperr.New(apperr.Conflict, "comment id is already used by another issue")
		}
		return struct{}{}, err
	})
	return err
}
