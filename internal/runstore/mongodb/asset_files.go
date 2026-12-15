// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	assetFileManifests       = "execution_asset_file_manifests"
	assetFileChunks          = "execution_asset_file_chunks"
	assetFileChunkBytes      = 1 << 20
	assetFileWriteTimeout    = 2 * time.Minute
	assetFileStagingLifetime = 5 * time.Minute
	assetFileStaging         = "staging"
	assetFilePublished       = "published"
	assetFileGarbage         = "garbage"
)

type assetFileRef struct {
	ID          bson.ObjectID `bson:"id"`
	Path        string        `bson:"path"`
	Size        int64         `bson:"size"`
	SHA256      string        `bson:"sha256"`
	Mode        uint32        `bson:"mode"`
	UpdatedAtNS int64         `bson:"updated_at_ns"`
}

func (ref assetFileRef) parts() int {
	return int((ref.Size + assetFileChunkBytes - 1) / assetFileChunkBytes)
}

func (ref assetFileRef) metadata() domain.SkillFileRef {
	return domain.SkillFileRef{Path: ref.Path, Size: ref.Size, SHA256: ref.SHA256, Mode: ref.Mode, UpdatedAt: time.Unix(0, ref.UpdatedAtNS).UTC()}
}

type assetFileManifest struct {
	ID        bson.ObjectID `bson:"_id"`
	State     string        `bson:"state"`
	Written   int           `bson:"written"`
	CleanupAt time.Time     `bson:"cleanup_at"`
}

type assetFileChunkKey struct {
	FileID bson.ObjectID `bson:"file_id"`
	Part   int           `bson:"part"`
}

type assetFileChunk struct {
	ID   assetFileChunkKey `bson:"_id"`
	Data []byte            `bson:"data"`
}

func assetFileState(id bson.ObjectID, state string) bson.D {
	return append(idFilter(id), bson.E{Key: "state", Value: state})
}

func assetFileParts(id bson.ObjectID) bson.D {
	return bson.D{{Key: "_id.file_id", Value: id}}
}

// The live header owns the ordered file list. Each file has an immutable body
// generation, so the final transaction only moves state and swaps references.
func (r *AssetsRepo) stageAssetFiles(ctx context.Context, inputs []assetstore.FileInput, fileLimit, totalLimit int64, countLimit int) ([]assetFileRef, error) {
	if len(inputs) == 0 || len(inputs) > countLimit {
		return nil, errors.New("invalid asset file count")
	}
	seen := make(map[string]bool, len(inputs))
	var total int64
	refs := make([]assetFileRef, len(inputs))
	now := time.Now().UTC()
	for i, input := range inputs {
		if err := validateAssetPath(input.Path); err != nil {
			return nil, err
		}
		if seen[input.Path] {
			return nil, fmt.Errorf("duplicate asset file path %q", input.Path)
		}
		seen[input.Path] = true
		size := int64(len(input.Content))
		total += size
		if size > fileLimit || total > totalLimit {
			return nil, fmt.Errorf("asset file %q exceeds per-file or package limit", input.Path)
		}
		sum := sha256.Sum256(input.Content)
		refs[i] = assetFileRef{ID: bson.NewObjectID(), Path: input.Path, Size: size, SHA256: hex.EncodeToString(sum[:]), Mode: domain.NormalizeSkillFileMode(input.Mode), UpdatedAtNS: now.UnixNano()}
	}
	for i, input := range inputs {
		if err := r.stageAssetFile(ctx, refs[i], input.Content); err != nil {
			return refs, err
		}
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Path < refs[j].Path })
	return refs, nil
}

func validateAssetPath(path string) error {
	if err := domain.ValidateRelativeFilePath(path); err != nil {
		return err
	}
	if path != strings.TrimSpace(path) || strings.ContainsAny(path, "\\\x00") {
		return fmt.Errorf("invalid asset file path %q", path)
	}
	return nil
}

func (r *AssetsRepo) stageAssetFile(ctx context.Context, ref assetFileRef, data []byte) error {
	manifests := r.db.Collection(assetFileManifests)
	staged := assetFileManifest{ID: ref.ID, State: assetFileStaging, CleanupAt: time.Now().Add(assetFileStagingLifetime)}
	if _, err := manifests.InsertOne(ctx, staged); err != nil {
		return err
	}
	for part := range ref.parts() {
		block := data[part*assetFileChunkBytes : min(len(data), (part+1)*assetFileChunkBytes)]
		err := assetWrite(ctx, r, func(ctx context.Context) error {
			filter := append(assetFileState(ref.ID, assetFileStaging), bson.E{Key: "written", Value: part})
			update := bson.D{{Key: "$inc", Value: bson.D{{Key: "written", Value: 1}}}}
			result, err := manifests.UpdateOne(ctx, filter, update)
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				return errors.New("asset file staging expired")
			}
			chunk := assetFileChunk{ID: assetFileChunkKey{FileID: ref.ID, Part: part}, Data: block}
			_, err = r.db.Collection(assetFileChunks).InsertOne(ctx, chunk)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func assetRefIDs(refs []assetFileRef) []bson.ObjectID {
	ids := make([]bson.ObjectID, len(refs))
	for i, ref := range refs {
		ids[i] = ref.ID
	}
	return ids
}

func assetRefFilter(refs []assetFileRef, state string) bson.D {
	return bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: assetRefIDs(refs)}}}, {Key: "state", Value: state}}
}

func (r *AssetsRepo) publishAssetFiles(ctx context.Context, refs []assetFileRef) error {
	if len(refs) == 0 {
		return nil
	}
	filters := make(bson.A, 0, len(refs))
	for _, ref := range refs {
		filters = append(filters, bson.D{{Key: "_id", Value: ref.ID}, {Key: "written", Value: ref.parts()}})
	}
	filter := bson.D{{Key: "state", Value: assetFileStaging}, {Key: "$or", Value: filters}}
	update := bson.D{
		{Key: "$set", Value: bson.D{{Key: "state", Value: assetFilePublished}}},
		{Key: "$unset", Value: bson.D{{Key: "cleanup_at", Value: ""}}},
	}
	result, err := r.db.Collection(assetFileManifests).UpdateMany(ctx, filter, update)
	if err == nil && result.MatchedCount != int64(len(refs)) {
		return errors.New("asset file staging is incomplete")
	}
	return err
}

func assetFileRetireUpdate() bson.D {
	return bson.D{{Key: "$set", Value: bson.D{{Key: "state", Value: assetFileGarbage}, {Key: "cleanup_at", Value: time.Now()}}}}
}

func (r *AssetsRepo) retireAssetFiles(ctx context.Context, refs []assetFileRef) error {
	if len(refs) == 0 {
		return nil
	}
	result, err := r.db.Collection(assetFileManifests).UpdateMany(ctx, assetRefFilter(refs, assetFilePublished), assetFileRetireUpdate())
	if err == nil && result.MatchedCount != int64(len(refs)) {
		return errors.New("published asset file manifest is missing")
	}
	return err
}

func (r *AssetsRepo) withStagedAssetFiles(inputs []assetstore.FileInput, limits assetFileLimits, apply func(context.Context, []assetFileRef) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), assetFileWriteTimeout)
	defer cancel()
	refs, err := r.stageAssetFiles(ctx, inputs, limits.fileBytes, limits.totalBytes, limits.count)
	if len(refs) > 0 {
		defer r.cleanUpAssetWrite(refs)
	}
	if err != nil {
		return err
	}
	return assetWrite(ctx, r, func(ctx context.Context) error {
		if err := apply(ctx, refs); err != nil {
			return err
		}
		return r.publishAssetFiles(ctx, refs)
	})
}

type assetFileLimits struct {
	fileBytes, totalBytes int64
	count                 int
}

func (r *AssetsRepo) readAssetFile(ctx context.Context, ref assetFileRef) ([]byte, error) {
	if ref.ID.IsZero() || ref.Size < 0 || ref.Size > domain.SkillFileMaxBytes {
		return nil, errors.New("invalid published asset file reference")
	}
	parts := r.db.Collection(assetFileChunks)
	options := options.Find().SetSort(bson.D{{Key: "_id.part", Value: 1}})
	cursor, err := parts.Find(ctx, assetFileParts(ref.ID), options)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	data := make([]byte, 0, ref.Size)
	for part := 0; cursor.Next(ctx); part++ {
		var chunk assetFileChunk
		if err := cursor.Decode(&chunk); err != nil {
			return nil, err
		}
		expected := min(assetFileChunkBytes, int(ref.Size)-len(data))
		if chunk.ID.Part != part || expected <= 0 || len(chunk.Data) != expected {
			return nil, errors.New("invalid published asset file chunk")
		}
		data = append(data, chunk.Data...)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if int64(len(data)) != ref.Size || hex.EncodeToString(sum[:]) != ref.SHA256 {
		return nil, errors.New("published asset file verification failed")
	}
	return data, nil
}

// Authorization, header and bytes use a single snapshot. Concurrent replacing
// or cleaning an old generation cannot change which bytes a reader sees.
func (r *AssetsRepo) assetContents(collection string, id string, matches func(assetDoc) bool, path string) (map[string][]byte, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (map[string][]byte, error) {
		doc, err := readAssetDoc(ctx, r.db.Collection(collection), id, false)
		if err != nil {
			return nil, err
		}
		if matches != nil && !matches(doc) {
			return nil, assetstore.ErrChanged
		}
		out := make(map[string][]byte)
		for _, ref := range doc.Files {
			if path != "" && path != ref.Path {
				continue
			}
			content, err := r.readAssetFile(ctx, ref)
			if err != nil {
				return nil, err
			}
			out[ref.Path] = content
		}
		return out, nil
	})
}
