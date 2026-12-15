// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const issueImageChunkBytes = 1 << 20

type issueImageManifest struct {
	Snapshot gocql.UUID            `json:"snapshot"`
	Images   []issueImageReference `json:"images"`
}

type issueImageReference struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	MediaType string `json:"mediaType"`
	Size      int    `json:"size"`
	Digest    string `json:"digest"`
}

func validIssueImageMedia(media string) bool {
	switch media {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
		return true
	default:
		return false
	}
}

func validateIssueImages(images []issuestore.Image) ([]issueImageReference, error) {
	if len(images) > issuestore.MaxIssueImages {
		return nil, apperr.New(apperr.Invalid, "too many issue images")
	}
	references := make([]issueImageReference, 0, len(images))
	seen := make(map[string]bool, len(images))
	total := 0
	for _, image := range images {
		if !validProjectID(image.ID) || seen[image.ID] || !utf8.ValidString(image.Name) || utf8.RuneCountInString(image.Name) > 255 ||
			len(image.Data) > issuestore.MaxIssueImageBytes || !validIssueImageMedia(image.MediaType) || http.DetectContentType(image.Data) != image.MediaType {
			return nil, apperr.New(apperr.Invalid, "invalid issue image, size, or media type")
		}
		seen[image.ID] = true
		total += len(image.Data)
		if total > issuestore.MaxIssueImagesBytes {
			return nil, apperr.New(apperr.Invalid, "issue images exceed the total size limit")
		}
		references = append(references, issueImageReference{ID: image.ID, Name: image.Name, MediaType: image.MediaType, Size: len(image.Data), Digest: artifactDigest(image.Data)})
	}
	return references, nil
}

func decodeIssueImageManifest(data []byte) (issueImageManifest, error) {
	if len(data) == 0 {
		return issueImageManifest{}, nil
	}
	var manifest issueImageManifest
	if len(data) > 32<<10 || json.Unmarshal(data, &manifest) != nil || manifest.Snapshot == (gocql.UUID{}) ||
		len(manifest.Images) == 0 || len(manifest.Images) > issuestore.MaxIssueImages {
		return issueImageManifest{}, errIssueContentInvalid
	}
	total := 0
	seen := make(map[string]bool, len(manifest.Images))
	for _, image := range manifest.Images {
		if !validProjectID(image.ID) || seen[image.ID] || !validIssueImageMedia(image.MediaType) || image.Size <= 0 ||
			image.Size > issuestore.MaxIssueImageBytes || utf8.RuneCountInString(image.Name) > 255 ||
			image.Digest == "" || canonicalSHA256(image.Digest) != image.Digest {
			return issueImageManifest{}, errIssueContentInvalid
		}
		seen[image.ID] = true
		total += image.Size
		if total > issuestore.MaxIssueImagesBytes {
			return issueImageManifest{}, errIssueContentInvalid
		}
	}
	return manifest, nil
}

// CreateIssueWithImages stages private chunks first. One issue insertion
// publishes every image reference, so readers cannot see an incomplete set.
func (r *IssuesRepo) CreateIssueWithImages(issue domain.Issue, images []issuestore.Image) error {
	if !validProjectID(issue.ID) {
		return apperr.New(apperr.Invalid, "invalid issue ID")
	}
	references, err := validateIssueImages(images)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	scope := &issueWriteScope{}
	if len(references) == 0 {
		_, err := r.writeIssue(ctx, issue, scope, nil, nil)
		return err
	}
	if _, found, err := r.issueRecord(ctx, issue.ID, 0); err != nil || found {
		if found {
			return issuestore.ErrIssueScopeChanged
		}
		return err
	}
	snapshot, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			_ = r.query(cleanup, "DELETE FROM "+r.imageChunks+" WHERE snapshot_id=?", snapshot).
				Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Idempotent(true).Exec()
		}
	}()
	if err := r.stageIssueImages(ctx, snapshot, images); err != nil {
		return err
	}
	manifest, err := json.Marshal(issueImageManifest{Snapshot: snapshot, Images: references})
	if err != nil || len(manifest) > 32<<10 {
		return errIssueContentInvalid
	}
	_, err = r.writeIssue(ctx, issue, scope, manifest, nil)
	keep = err == nil || errors.Is(err, ErrIssueContentCommitUnknown)
	return err
}

func (r *IssuesRepo) stageIssueImages(ctx context.Context, snapshot gocql.UUID, images []issuestore.Image) error {
	query := "INSERT INTO " + r.imageChunks + " (snapshot_id,image_position,sequence,data,digest) VALUES (?,?,?,?,?)"
	for position, image := range images {
		for offset := 0; offset < len(image.Data); offset += issueImageChunkBytes {
			data := image.Data[offset:min(offset+issueImageChunkBytes, len(image.Data))]
			if err := r.query(ctx, query, snapshot, position, offset/issueImageChunkBytes, data, artifactDigest(data)).
				Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
				return err
			}
		}
	}
	return nil
}

func issueImageMetadata(manifest issueImageManifest) []issuestore.Image {
	images := make([]issuestore.Image, 0, len(manifest.Images))
	for _, image := range manifest.Images {
		images = append(images, issuestore.Image{ID: image.ID, Name: image.Name})
	}
	return images
}

func (r *IssuesRepo) IssueImages(id string) ([]issuestore.Image, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, _, err := r.issueRecord(ctx, id, issueImages)
	if err != nil {
		return nil, err
	}
	if row.deletionState == issueDeletionComplete {
		return nil, issuestore.ErrIssueNotFound
	}
	manifest, err := decodeIssueImageManifest(row.images)
	if err != nil {
		return nil, err
	}
	return issueImageMetadata(manifest), nil
}

func (r *IssuesRepo) IssueImage(id, imageID string) (issuestore.Image, error) {
	return r.issueImage(context.Background(), id, imageID, nil)
}

func (r *IssuesRepo) IssueImageForScope(ctx context.Context, id, project, imageID string) (issuestore.Image, error) {
	return r.issueImage(ctx, id, imageID, &project)
}

func (r *IssuesRepo) issueImage(ctx context.Context, id, imageID string, project *string) (issuestore.Image, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, found, err := r.issueRecord(ctx, id, issueImages)
	if err != nil {
		return issuestore.Image{}, err
	}
	if !found || row.deletionState == issueDeletionRetiring || row.deletionState == issueDeletionComplete {
		return issuestore.Image{}, issuestore.ErrImageNotFound
	}
	if project != nil && row.project != *project {
		return issuestore.Image{}, issuestore.ErrIssueScopeChanged
	}
	manifest, err := decodeIssueImageManifest(row.images)
	if err != nil {
		return issuestore.Image{}, err
	}
	for position, image := range manifest.Images {
		if image.ID != imageID {
			continue
		}
		data, err := r.readIssueImage(ctx, manifest.Snapshot, position, image)
		if err != nil {
			return issuestore.Image{}, err
		}
		if project != nil || r.deletionEnabled {
			current, found, err := r.issueRecord(ctx, id, 0)
			if err != nil {
				return issuestore.Image{}, err
			}
			if !found || current.deletionState == issueDeletionRetiring || current.deletionState == issueDeletionComplete {
				return issuestore.Image{}, issuestore.ErrImageNotFound
			}
			if project != nil && current.project != *project {
				return issuestore.Image{}, issuestore.ErrIssueScopeChanged
			}
		}
		return issuestore.Image{ID: image.ID, Name: image.Name, MediaType: image.MediaType, Data: data}, nil
	}
	return issuestore.Image{}, issuestore.ErrImageNotFound
}

func (r *IssuesRepo) readIssueImage(ctx context.Context, snapshot gocql.UUID, position int, image issueImageReference) ([]byte, error) {
	query := "SELECT sequence,data,digest FROM " + r.imageChunks + " WHERE snapshot_id=? AND image_position=?"
	iter := r.query(ctx, query, snapshot, position).Consistency(gocql.LocalQuorum).PageSize(4).Iter()
	result := make([]byte, 0, image.Size)
	var seq, expected int
	var data []byte
	var digest string
	for iter.Scan(&seq, &data, &digest) {
		if seq != expected || len(data) == 0 || len(data) != min(issueImageChunkBytes, image.Size-len(result)) || artifactDigest(data) != digest {
			_ = iter.Close()
			return nil, errIssueContentInvalid
		}
		result = append(result, data...)
		expected++
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	if len(result) != image.Size || artifactDigest(result) != image.Digest {
		return nil, errIssueContentInvalid
	}
	return result, nil
}
