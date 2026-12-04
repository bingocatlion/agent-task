// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	planPartPreviewFile = "preview-file"
	planPartPreviewView = "preview-view"
	planPreviewPartSize = 1 << 20
	maxPlanPreviewBytes = 64 << 20
)

// savePlanPreview keeps ciphertext parts below the BSON document size limit.
func (s *Store) savePlanPreview(ctx context.Context, row planPreviewDocument, view storage.PlanImportPreview,
	manifest storage.PlanStageInput, files map[string]string) error {
	header, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	defer clear(header)
	if len(header) > maxPlanManifestBytes {
		return fault("TOO_LARGE", "OpenSpec preview manifest exceeds four MiB.")
	}
	row.Manifest, err = s.sealPlanBytes(row.ID, "preview-manifest", "", header)
	if err != nil {
		return err
	}
	body, err := json.Marshal(view)
	if err != nil {
		return err
	}
	defer clear(body)
	if len(body) > maxPlanPreviewBytes {
		return fault("TOO_LARGE", "OpenSpec preview exceeds 64 MiB.")
	}
	row.ViewSize, row.ViewDigest = len(body), bytesDigest(body)
	parts, err := s.splitPlanParts(row.ID, planPartPreviewView, body)
	if err != nil {
		return err
	}
	for _, path := range slices.Sorted(maps.Keys(files)) {
		part, err := s.newPlanFilePart(row.ID, planPartPreviewFile, path, []byte(files[path]))
		if err != nil {
			return err
		}
		parts = append(parts, part)
	}
	if _, err := s.db.Collection(planPreviewCollection).InsertOne(ctx, row); err != nil {
		return err
	}
	_, err = s.db.Collection(planBundlePartCollection).InsertMany(ctx, parts)
	return err
}

func (s *Store) splitPlanParts(id planResourceID, kind string, raw []byte) ([]planBundlePart, error) {
	parts := make([]planBundlePart, 0, planPartCount(len(raw)))
	for offset := 0; offset < len(raw); offset += planPreviewPartSize {
		number := planPartNumber(len(parts))
		segment := raw[offset:min(offset+planPreviewPartSize, len(raw))]
		sealed, err := s.sealPlanBytes(id, kind, number, segment)
		if err != nil {
			return nil, err
		}
		key := planBundlePartID{Resource: id, Kind: kind, Part: number}
		parts = append(parts, planBundlePart{ID: key, Content: sealed})
	}
	return parts, nil
}

func planPartCount(size int) int {
	if size == 0 {
		return 0
	}
	return (size-1)/planPreviewPartSize + 1
}

func planPartNumber(index int) string { return fmt.Sprintf("%08d", index) }

func (s *Store) readPlanPreviewView(ctx context.Context, id planResourceID) (storage.PlanImportPreview, error) {
	row, err := s.readPlanPreviewRecord(ctx, id)
	if err != nil {
		return storage.PlanImportPreview{}, err
	}
	return s.openPlanPreviewView(ctx, row)
}

func (s *Store) readPlanPreviewRecord(ctx context.Context, id planResourceID) (planPreviewDocument, error) {
	var row planPreviewDocument
	err := s.db.Collection(planPreviewCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, fault("NOT_FOUND", "OpenSpec preview not found in the requested change.")
	}
	if err != nil {
		return row, err
	}
	if row.ID != id || !validPlanPreviewMetadata(row) {
		return row, errors.New("MongoDB OpenSpec preview has invalid coordinates")
	}
	return row, nil
}

func (s *Store) openPlanPreviewView(ctx context.Context, row planPreviewDocument) (storage.PlanImportPreview, error) {
	var empty storage.PlanImportPreview
	if !validPlanPreviewMetadata(row) ||
		row.ViewSize <= 0 || row.ViewSize > maxPlanPreviewBytes || !storage.ValidSHA256(row.ViewDigest) {
		return empty, errors.New("MongoDB OpenSpec preview metadata is invalid")
	}
	body, err := s.readPlanParts(ctx, row.ID, planPartPreviewView, row.ViewSize, row.ViewDigest)
	if err != nil {
		return empty, err
	}
	defer clear(body)
	return decodePlanPreviewView(row, body)
}

func decodePlanPreviewView(row planPreviewDocument, body []byte) (storage.PlanImportPreview, error) {
	var empty storage.PlanImportPreview
	var view storage.PlanImportPreview
	if err := json.Unmarshal(body, &view); err != nil {
		return empty, err
	}
	if view.ImportID != row.ID.Reference || view.ManifestSHA256 != row.Digest || view.ExpectedPlanVersion != row.ExpectedVersion {
		return empty, errors.New("MongoDB OpenSpec preview view has invalid coordinates")
	}
	return view, nil
}

func (s *Store) readPlanParts(ctx context.Context, id planResourceID, kind string, size int, digest string) ([]byte, error) {
	if size <= 0 || !storage.ValidSHA256(digest) {
		return nil, errors.New("MongoDB OpenSpec content proof is invalid")
	}
	count := planPartCount(size)
	query := options.Find().SetSort(bson.D{{Key: "_id.part", Value: 1}}).SetLimit(int64(count + 1))
	cursor, err := s.db.Collection(planBundlePartCollection).Find(ctx, planPartFilter(id, kind), query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	body := make([]byte, 0, min(size, planPreviewPartSize))
	verified := false
	defer func() {
		if !verified {
			clear(body)
		}
	}()
	for index := 0; cursor.Next(ctx); index++ {
		var part planBundlePart
		if err := cursor.Decode(&part); err != nil {
			return nil, err
		}
		expected := min(size-len(body), planPreviewPartSize)
		key := planBundlePartID{Resource: id, Kind: kind, Part: planPartNumber(index)}
		if expected <= 0 || part.ID != key || part.Path != "" || len(part.Content) > expected+128 {
			return nil, errors.New("MongoDB OpenSpec content parts are invalid")
		}
		raw, err := s.openPlanBytes(id, key.Kind, key.Part, part.Content)
		if err != nil {
			return nil, err
		}
		if len(raw) != expected {
			clear(raw)
			return nil, errors.New("MongoDB OpenSpec content part does not match its stored size")
		}
		body = append(body, raw...)
		clear(raw)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	if len(body) != size || bytesDigest(body) != digest {
		return nil, errors.New("MongoDB OpenSpec content does not match its published proof")
	}
	verified = true
	return body, nil
}

func (s *Store) readPlanFiles(ctx context.Context, id planResourceID, kind string,
	proofs map[string]storage.PlanStageFileProof) (map[string]string, error) {
	query := options.Find().SetLimit(int64(len(proofs) + 1))
	cursor, err := s.db.Collection(planBundlePartCollection).Find(ctx, planPartFilter(id, kind), query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	files := make(map[string]string, len(proofs))
	for cursor.Next(ctx) {
		var part planBundlePart
		if err := cursor.Decode(&part); err != nil {
			return nil, err
		}
		path := part.Path
		proof, declared := proofs[path]
		_, duplicated := files[path]
		expected := planBundlePartID{Resource: id, Kind: kind, Part: digestCredential(path)}
		if !declared || duplicated || part.ID != expected || len(part.Content) > proof.Size+128 {
			return nil, fault("CONFLICT", "Stored OpenSpec file no longer matches its manifest.")
		}
		raw, err := s.openPlanBytes(id, kind, path, part.Content)
		if err != nil {
			return nil, err
		}
		if !matchesPlanFileProof(raw, proof) {
			clear(raw)
			return nil, fault("CONFLICT", "Stored OpenSpec file no longer matches its manifest.")
		}
		files[path] = string(raw)
		clear(raw)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	if len(files) != len(proofs) {
		return nil, fault("CONFLICT", "Upload every declared OpenSpec file before requesting a preview.")
	}
	return files, nil
}
