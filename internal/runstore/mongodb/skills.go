// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ assetstore.SkillFileSnapshots = (*AssetsRepo)(nil)

var skillFileLimits = assetFileLimits{domain.SkillFileMaxBytes, domain.SkillTotalMaxBytes, domain.SkillMaxFileCount}

func skillDefinition(doc assetDoc) (domain.SkillDefinition, error) {
	skill, err := assetPayload[domain.SkillDefinition](doc)
	if err != nil || skill.ID != doc.ID {
		return domain.SkillDefinition{}, errors.New("invalid persisted skill")
	}
	if len(doc.Files) > 0 {
		skill.FileRefs = make([]domain.SkillFileRef, 0, len(doc.Files))
		for _, ref := range doc.Files {
			skill.FileRefs = append(skill.FileRefs, ref.metadata())
		}
	}
	return skill, nil
}

func (r *AssetsRepo) Skills() []domain.SkillDefinition {
	return listAssets(r.db.Collection(executionSkills), skillDefinition)
}

func (r *AssetsRepo) Skill(id string) (domain.SkillDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := readAssetDoc(ctx, r.db.Collection(executionSkills), id, false)
	if err != nil {
		return domain.SkillDefinition{}, false
	}
	skill, err := skillDefinition(doc)
	return skill, err == nil
}

func (r *AssetsRepo) CreateSkill(skill domain.SkillDefinition) error {
	if skill.Content == "" {
		return assetWrite(context.Background(), r, func(ctx context.Context) error {
			return r.writeSkillSnapshot(ctx, skill, nil, true)
		})
	}
	input := assetstore.FileInput{Path: "SKILL.md", Content: []byte(skill.Content)}
	skill.Content = ""
	return r.PutSkillSnapshot(skill, []assetstore.FileInput{input}, true)
}

func (r *AssetsRepo) PutSkill(skill domain.SkillDefinition) error {
	if err := validateAssetID(skill.ID); err != nil {
		return err
	}
	return assetWrite(context.Background(), r, func(ctx context.Context) error {
		collection := r.db.Collection(executionSkills)
		doc, err := readAssetDoc(ctx, collection, skill.ID, true)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		var updated time.Time
		if err == nil {
			current, err := skillDefinition(doc)
			if err != nil {
				return err
			}
			updated = current.UpdatedAt
		}
		return writeSkillDoc(ctx, collection, doc, skill, updated)
	})
}

func (r *AssetsRepo) SaveSkillMetadata(skill, previous domain.SkillDefinition) error {
	return r.updateSkill(context.Background(), skill.ID, &previous, func(ctx context.Context, doc assetDoc, current domain.SkillDefinition) error {
		next := skill
		next.ID, next.Files, next.Content, next.Source = current.ID, current.Files, current.Content, current.Source
		return writeSkillDoc(ctx, r.db.Collection(executionSkills), doc, next, current.UpdatedAt)
	})
}

func sameSkillScope(current, previous domain.SkillDefinition) bool {
	return current.ID == previous.ID && current.ProjectID == previous.ProjectID
}

func sameSkillSource(current, previous *domain.SkillSource) bool {
	if current == nil || previous == nil {
		return current == previous
	}
	return current.Provider == previous.Provider && current.Namespace == previous.Namespace && current.Slug == previous.Slug &&
		current.Version == previous.Version && current.InstalledAt.Equal(previous.InstalledAt) && current.UpdatedAt.Equal(previous.UpdatedAt)
}

func writeSkillDoc(ctx context.Context, collection *mongo.Collection, doc assetDoc, value domain.SkillDefinition, previousTime time.Time) error {
	value.FileRefs = nil
	value.UpdatedAt = laterAssetTime(previousTime)
	return writeAssetDoc(ctx, collection, doc, value.ID, value)
}

func (r *AssetsRepo) PutSkillSnapshot(skill domain.SkillDefinition, files []assetstore.FileInput, create bool) error {
	return r.withStagedAssetFiles(files, skillFileLimits, func(ctx context.Context, refs []assetFileRef) error {
		return r.writeSkillSnapshot(ctx, skill, refs, create)
	})
}

func (r *AssetsRepo) writeSkillSnapshot(ctx context.Context, skill domain.SkillDefinition, refs []assetFileRef, create bool) error {
	if skill.ID == "" || skill.Name == "" {
		return errors.New("skill id and name are required")
	}
	collection := r.db.Collection(executionSkills)
	doc, err := readAssetDoc(ctx, collection, skill.ID, true)
	var updated time.Time
	if err == nil {
		if create {
			return assetstore.ErrSkillExists
		}
		current, err := skillDefinition(doc)
		if err != nil {
			return err
		}
		updated = current.UpdatedAt
	} else if !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	if err := r.retireAssetFiles(ctx, doc.Files); err != nil {
		return err
	}
	doc.Files = refs
	return writeSkillDoc(ctx, collection, doc, skill, updated)
}

type skillChange func(context.Context, assetDoc, domain.SkillDefinition) error

func (r *AssetsRepo) updateSkill(ctx context.Context, id string, previous *domain.SkillDefinition, change skillChange) error {
	return assetWrite(ctx, r, func(ctx context.Context) error {
		return r.updateSkillInTx(ctx, id, previous, change)
	})
}

func (r *AssetsRepo) updateSkillInTx(ctx context.Context, id string, previous *domain.SkillDefinition, change skillChange) error {
	doc, err := readAssetDoc(ctx, r.db.Collection(executionSkills), id, true)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if previous != nil {
			return assetstore.ErrChanged
		}
		return errors.New("skill not found")
	}
	if err != nil {
		return err
	}
	skill, err := skillDefinition(doc)
	if err != nil {
		return err
	}
	if previous != nil && !sameSkillScope(skill, *previous) {
		return assetstore.ErrChanged
	}
	return change(ctx, doc, skill)
}

func (r *AssetsRepo) replaceSkillFiles(ctx context.Context, doc assetDoc, skill domain.SkillDefinition, refs []assetFileRef) error {
	if err := r.retireAssetFiles(ctx, doc.Files); err != nil {
		return err
	}
	doc.Files = refs
	return writeSkillDoc(ctx, r.db.Collection(executionSkills), doc, skill, skill.UpdatedAt)
}

func (r *AssetsRepo) UpdateSkillSource(previous domain.SkillDefinition, next domain.SkillSource, files []assetstore.FileInput) error {
	return r.withStagedAssetFiles(files, skillFileLimits, func(ctx context.Context, refs []assetFileRef) error {
		return r.updateSkillInTx(ctx, previous.ID, &previous, func(ctx context.Context, doc assetDoc, skill domain.SkillDefinition) error {
			if skill.Source == nil || !sameSkillSource(skill.Source, previous.Source) {
				return assetstore.ErrChanged
			}
			skill.Source = &next
			return r.replaceSkillFiles(ctx, doc, skill, refs)
		})
	})
}

func (r *AssetsRepo) DeleteSkill(id string) error {
	defer r.cleanUpAssetWrite(nil)
	return r.updateSkill(context.Background(), id, nil, func(ctx context.Context, doc assetDoc, _ domain.SkillDefinition) error {
		return r.deleteAsset(ctx, executionSkills, doc)
	})
}

func (r *AssetsRepo) deleteAsset(ctx context.Context, collection string, doc assetDoc) error {
	if err := r.retireAssetFiles(ctx, doc.Files); err != nil {
		return err
	}
	result, err := r.db.Collection(collection).DeleteOne(ctx, idFilter(doc.ID))
	if err == nil && result.DeletedCount != 1 {
		return errWriteRace
	}
	return err
}

func (r *AssetsRepo) PutSkillFiles(id string, files []assetstore.FileInput) error {
	return r.putSkillFiles(id, nil, files)
}

func (r *AssetsRepo) PutSkillFilesForSnapshot(previous domain.SkillDefinition, files []assetstore.FileInput) error {
	return r.putSkillFiles(previous.ID, &previous, files)
}

func (r *AssetsRepo) putSkillFiles(id string, previous *domain.SkillDefinition, files []assetstore.FileInput) error {
	return r.withStagedAssetFiles(files, skillFileLimits, func(ctx context.Context, refs []assetFileRef) error {
		return r.updateSkillInTx(ctx, id, previous, func(ctx context.Context, doc assetDoc, skill domain.SkillDefinition) error {
			if skill.Source != nil {
				return assetstore.ErrChanged
			}
			return r.replaceSkillFiles(ctx, doc, skill, refs)
		})
	})
}

func (r *AssetsRepo) DeleteSkillFile(id, path string) error {
	return r.deleteSkillFile(id, path, nil)
}

func (r *AssetsRepo) DeleteSkillFileForSnapshot(previous domain.SkillDefinition, path string) error {
	return r.deleteSkillFile(previous.ID, path, &previous)
}

func (r *AssetsRepo) deleteSkillFile(id, path string, previous *domain.SkillDefinition) error {
	if err := validateAssetPath(path); err != nil {
		return err
	}
	defer r.cleanUpAssetWrite(nil)
	return r.updateSkill(context.Background(), id, previous, func(ctx context.Context, doc assetDoc, skill domain.SkillDefinition) error {
		if skill.Source != nil {
			return assetstore.ErrChanged
		}
		if err := r.detachAssetFile(ctx, &doc, path); err != nil {
			return err
		}
		return writeSkillDoc(ctx, r.db.Collection(executionSkills), doc, skill, skill.UpdatedAt)
	})
}

func (r *AssetsRepo) detachAssetFile(ctx context.Context, doc *assetDoc, path string) error {
	for i, ref := range doc.Files {
		if ref.Path == path {
			if err := r.retireAssetFiles(ctx, []assetFileRef{ref}); err != nil {
				return err
			}
			doc.Files = slices.Delete(doc.Files, i, i+1)
			break
		}
	}
	return nil
}

func (r *AssetsRepo) SkillFileContent(id, path string) ([]byte, bool) {
	return r.skillFileContent(id, path, nil)
}

func (r *AssetsRepo) SkillFileContentForSnapshot(previous domain.SkillDefinition, path string) ([]byte, bool) {
	return r.skillFileContent(previous.ID, path, &previous)
}

func (r *AssetsRepo) skillFileContent(id, path string, previous *domain.SkillDefinition) ([]byte, bool) {
	if validateAssetPath(path) != nil {
		return nil, false
	}
	var matches func(assetDoc) bool
	if previous != nil {
		matches = func(doc assetDoc) bool {
			current, err := skillDefinition(doc)
			return err == nil && sameSkillScope(current, *previous)
		}
	}
	files, err := r.assetContents(executionSkills, id, matches, path)
	data, ok := files[path]
	return data, ok && err == nil
}

func (r *AssetsRepo) SkillFileContents(id string) map[string][]byte {
	files, _ := r.assetContents(executionSkills, id, nil, "")
	return files
}

func (r *AssetsRepo) SkillFileContentsForSnapshot(previous domain.SkillDefinition) (map[string][]byte, error) {
	return r.assetContents(executionSkills, previous.ID, func(doc assetDoc) bool {
		current, err := skillDefinition(doc)
		return err == nil && sameSkillScope(current, previous) && current.Shared == previous.Shared &&
			sameSkillSource(current.Source, previous.Source) && current.UpdatedAt.Equal(previous.UpdatedAt) &&
			slices.Equal(current.FileRefs, previous.FileRefs)
	}, "")
}

func (r *AssetsRepo) shareSkillInTx(ctx context.Context, id, projectID string) error {
	collection := r.db.Collection(executionSkills)
	doc, err := readAssetDoc(ctx, collection, id, true)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return err
	}
	skill, err := skillDefinition(doc)
	if err != nil || skill.Shared || (skill.ProjectID != "" && skill.ProjectID != projectID) {
		return err
	}
	skill.Shared = true
	return writeSkillDoc(ctx, collection, doc, skill, skill.UpdatedAt)
}
