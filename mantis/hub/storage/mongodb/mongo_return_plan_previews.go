// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) stageMongoReturnPlanPreview(ctx context.Context, rows *mongoReturnPlanRows, source storage.MongoReturnPlanPreview) error {
	defer clear(source.Payload)
	defer clear(source.View)
	defer clear(source.Result)
	id, err := s.checkedMongoReturnPlan(ctx, rows, source.MongoReturnPlanRef)
	if err != nil {
		return err
	}
	row := planPreviewDocument{ID: id, ExpectedVersion: source.Expected, PublishedVersion: source.Published, Digest: source.Digest,
		RepositoryID: source.Repository, SourceCommit: source.Commit,
		Created:  source.Created.UTC(),
		ViewSize: len(source.View), ViewDigest: bytesDigest(source.View), ResultSize: len(source.Result)}
	if _, duplicate := rows.previews[id]; duplicate || !validPlanPreviewMetadata(row) ||
		max(source.Expected, source.Published) > rows.versions[id.Plan] || len(source.View) > maxPlanPreviewBytes || len(source.Result) > maxPlanPreviewBytes {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec preview has invalid coordinates or versions.")
	}
	if _, err := decodePlanPreviewView(row, source.View); err != nil {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec view does not match its preview.")
	}
	if row.PublishedVersion != 0 {
		if _, err := decodePlanPublication(row, source.Result); err != nil || row.PublishedVersion-1 != row.ExpectedVersion {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec publication does not match its preview.")
		}
		row.ResultDigest = bytesDigest(source.Result)
	} else if len(source.Result) != 0 {
		return fault("SOURCE_MISMATCH", "An unpublished PostgreSQL return OpenSpec preview has a publication result.")
	}
	bundle, header, err := mongoReturnPreviewManifest(id, row, source.Payload)
	if err != nil {
		return err
	}
	defer clear(header)
	rows.previews[id] = mongoReturnLinkedPreview{expected: row.ExpectedVersion, published: row.PublishedVersion, manifest: bytesDigest(header)}
	rows.copied[planPreviewCollection]++
	rows.copied[planBundlePartCollection] += int64(len(bundle.Files) + planPartCount(row.ViewSize) + planPartCount(row.ResultSize))
	if rows.write {
		return s.insertMongoReturnPreview(ctx, row, bundle.Files, header, source.View, source.Result)
	}
	return s.compareMongoReturnPreview(ctx, row, bundle.Files, header, source.View, source.Result)
}

func mongoReturnPreviewManifest(id planResourceID, row planPreviewDocument, payload []byte) (storage.PlanBundleInput, []byte, error) {
	var bundle storage.PlanBundleInput
	if bytesDigest(payload) != row.Digest || json.Unmarshal(payload, &bundle) != nil || bundle.Project != id.Plan.Scope.Project ||
		bundle.Change != id.Plan.Change || bundle.RepositoryID != row.RepositoryID || bundle.SourceCommit != row.SourceCommit {
		return bundle, nil, fault("SOURCE_MISMATCH", "The PostgreSQL return OpenSpec preview payload does not match its recorded coordinates or digest.")
	}
	canonical, err := json.Marshal(bundle)
	if err != nil {
		return bundle, nil, err
	}
	matches := bytes.Equal(payload, canonical)
	clear(canonical)
	if !matches {
		return bundle, nil, fault("SOURCE_MISMATCH", "The PostgreSQL return OpenSpec preview payload cannot retain its fingerprint in MongoDB.")
	}
	manifest, err := planPreviewManifest(bundle)
	if err != nil {
		return bundle, nil, err
	}
	header, err := json.Marshal(manifest)
	if err == nil && len(header) > maxPlanManifestBytes {
		clear(header)
		return bundle, nil, fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec preview manifest exceeds the target size limit.")
	}
	return bundle, header, err
}

func (s *Store) insertMongoReturnPreview(ctx context.Context, row planPreviewDocument, files map[string]string, header, view, result []byte) error {
	var err error
	row.Manifest, err = s.sealPlanBytes(row.ID, "preview-manifest", "", header)
	if err != nil {
		return err
	}
	if err := s.insertMongoReturnPlanRow(ctx, planPreviewCollection, row); err != nil {
		return err
	}
	parts, err := s.splitPlanParts(row.ID, planPartPreviewView, view)
	if err != nil {
		return err
	}
	publication, err := s.splitPlanParts(row.ID, planPartPreviewResult, result)
	if err != nil {
		return err
	}
	parts = append(parts, publication...)
	for _, path := range slices.Sorted(maps.Keys(files)) {
		part, err := s.newPlanFilePart(row.ID, planPartPreviewFile, path, []byte(files[path]))
		if err != nil {
			return err
		}
		parts = append(parts, part)
	}
	_, err = s.db.Collection(planBundlePartCollection).InsertMany(ctx, parts)
	if mongo.IsDuplicateKeyError(err) {
		return mongoReturnCoreMismatch(planBundlePartCollection)
	}
	return err
}

func (s *Store) compareMongoReturnPreview(ctx context.Context, row planPreviewDocument, files map[string]string, header, view, result []byte) error {
	var actual planPreviewDocument
	if err := s.db.Collection(planPreviewCollection).FindOne(ctx, bson.D{{Key: "_id", Value: row.ID}}).Decode(&actual); err != nil {
		return mongoReturnCoreMismatch(planPreviewCollection)
	}
	sealed := actual.Manifest
	actual.Manifest, actual.Created = nil, actual.Created.UTC()
	if !reflect.DeepEqual(actual, row) || !s.matchesMongoReturnPlanBytes(row.ID, "preview-manifest", "", header, sealed) {
		return mongoReturnCoreMismatch(planPreviewCollection)
	}
	for _, part := range []struct {
		kind, digest string
		body         []byte
	}{{planPartPreviewView, row.ViewDigest, view}, {planPartPreviewResult, row.ResultDigest, result}} {
		if len(part.body) != 0 {
			body, err := s.readPlanParts(ctx, row.ID, part.kind, len(part.body), part.digest)
			matches := err == nil && bytes.Equal(body, part.body)
			clear(body)
			if !matches {
				return mongoReturnCoreMismatch(planBundlePartCollection)
			}
		}
	}
	for path, body := range files {
		if err := s.compareMongoReturnPlanFile(ctx, row.ID, planPartPreviewFile, path, []byte(body)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) matchesMongoReturnPlanBytes(id planResourceID, kind, part string, body, sealed []byte) bool {
	actual, err := s.openPlanBytes(id, kind, part, sealed)
	defer clear(actual)
	return err == nil && bytes.Equal(actual, body)
}

func (s *Store) insertMongoReturnPlanRow(ctx context.Context, collection string, row any) error {
	_, err := s.db.Collection(collection).InsertOne(ctx, row)
	if mongo.IsDuplicateKeyError(err) {
		return mongoReturnCoreMismatch(collection)
	}
	return err
}
