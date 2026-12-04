// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

type mongoPlanArchive struct {
	previews map[planResourceID]planPreviewDocument
	stages   map[planResourceID]planStageDocument
	parts    map[planBundlePartID]planBundlePart
	keys     map[contentKeyID]contentKeyDocument
}

func newMongoPlanArchive() mongoPlanArchive {
	return mongoPlanArchive{
		previews: make(map[planResourceID]planPreviewDocument),
		stages:   make(map[planResourceID]planStageDocument),
		parts:    make(map[planBundlePartID]planBundlePart),
		keys:     make(map[contentKeyID]contentKeyDocument),
	}
}

func (archive RuntimeArchive) PlanDraftCount() int {
	return len(archive.planDrafts.previews) + len(archive.planDrafts.stages)
}

func (archive RuntimeArchive) PlanDraftCounts() (previews, stages, parts int) {
	return len(archive.planDrafts.previews), len(archive.planDrafts.stages), len(archive.planDrafts.parts)
}

func (rows *mongoArchiveRows) projectPlanDrafts(ctx context.Context, archive *RuntimeArchive) error {
	drafts := rows.planDrafts
	projects := make(map[projectID]bool)
	for id, row := range drafts.previews {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !rows.validArchivePlanVersion(id, row.ExpectedVersion) || !validPlanPreviewMetadata(row) ||
			row.ViewSize <= 0 || row.ViewSize > maxPlanPreviewBytes || !archiveDigest(row.ViewDigest) ||
			row.PublishedVersion == 0 && (row.ResultSize != 0 || row.ResultDigest != "") {
			return errors.New("MongoDB archive OpenSpec preview has invalid coordinates or metadata")
		}
		if row.PublishedVersion != 0 && (row.PublishedVersion != row.ExpectedVersion+1 ||
			!rows.validArchivePlanVersion(id, row.PublishedVersion) || row.ResultSize <= 0 || !archiveDigest(row.ResultDigest)) {
			return errors.New("MongoDB archive OpenSpec publication has invalid coordinates or metadata")
		}
		if !drafts.hasPartCount(id, planPartPreviewView, row.ViewSize) ||
			!drafts.hasPartCount(id, planPartPreviewResult, row.ResultSize) {
			return errors.New("MongoDB archive OpenSpec has missing preview parts")
		}
		if !rows.validArchivePlanCipher(id.Plan.Scope, row.Manifest, maxPlanManifestBytes) {
			return errors.New("MongoDB archive OpenSpec preview has an invalid manifest envelope")
		}
		projects[id.Plan.Scope] = true
	}
	for id, row := range drafts.stages {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !rows.validArchivePlanVersion(id, row.ExpectedVersion) || !rows.validArchivePlanCipher(id.Plan.Scope, row.Manifest, maxPlanManifestBytes) {
			return errors.New("MongoDB archive OpenSpec stage has invalid coordinates or metadata")
		}
		if row.PreviewID != "" {
			linked, found := drafts.previews[planResourceID{Plan: id.Plan, Reference: row.PreviewID}]
			if !found || linked.ExpectedVersion != row.ExpectedVersion && linked.PublishedVersion != row.ExpectedVersion {
				return errors.New("MongoDB archive OpenSpec stage has no matching preview")
			}
		}
		projects[id.Plan.Scope] = true
	}
	for id, part := range drafts.parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !drafts.validPart(id, part.Path) || !rows.validArchivePlanCipher(id.Resource.Plan.Scope, part.Content, planPreviewPartSize) {
			return errors.New("MongoDB archive OpenSpec has an invalid or orphaned content part")
		}
	}
	for id, row := range rows.planKeys {
		_, hasDocument := archive.documentKeys[id]
		_, hasMemory := archive.memoryKeys[id]
		if projects[id.Project] && !hasDocument && !hasMemory {
			drafts.keys[id] = row
			archive.Unmapped[planContentKeyCollection]--
		}
	}
	if archive.Unmapped[planContentKeyCollection] == 0 {
		delete(archive.Unmapped, planContentKeyCollection)
	}
	archive.planDrafts = drafts
	return nil
}

func (rows *mongoArchiveRows) validArchivePlanVersion(id planResourceID, version int64) bool {
	_, project := rows.projects[id.Plan.Scope]
	return project && identifier.MatchString(id.Plan.Change) && identifier.MatchString(id.Reference) &&
		version >= 0 && version <= int64(rows.plans[id.Plan].ImportVersion)
}

func (rows *mongoArchiveRows) validArchivePlanCipher(project projectID, envelope []byte, limit int) bool {
	key, err := storage.ContentEnvelopeKeyID(envelope)
	registered, found := rows.planKeys[contentKeyID{Project: project, KeyID: key}]
	return err == nil && found && len(registered.Tag) == sha256.Size && len(envelope) <= limit+128
}

func (drafts mongoPlanArchive) hasPartCount(id planResourceID, kind string, size int) bool {
	count := planPartCount(size)
	if count > len(drafts.parts) {
		return false
	}
	for index := range count {
		if _, found := drafts.parts[planBundlePartID{Resource: id, Kind: kind, Part: planPartNumber(index)}]; !found {
			return false
		}
	}
	return true
}

func (drafts mongoPlanArchive) validPart(id planBundlePartID, path string) bool {
	switch id.Kind {
	case planPartStageFile:
		stage, found := drafts.stages[id.Resource]
		return found && stage.PreviewID == "" && validArchivePlanFile(path, id.Part)
	case planPartPreviewFile:
		_, found := drafts.previews[id.Resource]
		return found && validArchivePlanFile(path, id.Part)
	case planPartPreviewView, planPartPreviewResult:
		preview, found := drafts.previews[id.Resource]
		if !found || path != "" {
			return false
		}
		size := preview.ViewSize
		if id.Kind == planPartPreviewResult {
			size = preview.ResultSize
		}
		index, err := strconv.Atoi(id.Part)
		return err == nil && index >= 0 && index < planPartCount(size) && id.Part == planPartNumber(index)
	}
	return false
}

func validArchivePlanFile(path, part string) bool {
	return storage.PlanBundleDocumentName(path) != "" && part == digestCredential(path)
}

func compareArchivePlanID(a, b planResourceID) int {
	return cmp.Or(cmp.Compare(a.Plan.Scope.Project, b.Plan.Scope.Project), cmp.Compare(a.Plan.Change, b.Plan.Change),
		cmp.Compare(a.Reference, b.Reference))
}
