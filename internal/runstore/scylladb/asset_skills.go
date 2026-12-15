// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

var _ assetstore.SkillFileSnapshots = (*AssetsRepo)(nil)

var skillPackageLimits = packageAssetFileLimits{domain.SkillFileMaxBytes, domain.SkillTotalMaxBytes, domain.SkillMaxFileCount}

const packageAssetTimeout = 45 * time.Second

func skillAssetKey(id string) assetCatalogKey { return assetCatalogKey{kind: assetKindSkill, id: id} }

func readSkillAsset(record assetCatalogRecord) (domain.SkillDefinition, []packageAssetFile, error) {
	var skill domain.SkillDefinition
	if json.Unmarshal(record.payload, &skill) != nil || skill.ID != record.key.id || skill.UpdatedAt.IsZero() {
		return skill, nil, errors.New("invalid ScyllaDB execution Skill definition")
	}
	files, err := decodePackageAssetFiles(record.files, skillPackageLimits)
	if err != nil {
		return skill, nil, err
	}
	skill.FileRefs = nil
	for _, file := range files {
		skill.FileRefs = append(skill.FileRefs, file.SkillFileRef)
	}
	return skill, files, nil
}

func writeSkillAsset(tx *assetCatalogMutation, record assetCatalogRecord, skill domain.SkillDefinition, previous time.Time) error {
	if !validProjectID(skill.ID) || skill.ProjectID != "" && !validProjectID(skill.ProjectID) {
		return errors.New("invalid ScyllaDB execution Skill identity")
	}
	skill.FileRefs = nil
	skill.UpdatedAt = laterTime(tx.head.now, previous.Add(time.Nanosecond))
	payload, err := json.Marshal(skill)
	if err != nil {
		return err
	}
	record.key, record.payload = skillAssetKey(skill.ID), payload
	tx.put(record)
	return nil
}

func sameSkillAssetScope(current, previous domain.SkillDefinition) bool {
	return current.ID == previous.ID && current.ProjectID == previous.ProjectID
}

func sameSkillAssetSource(current, previous *domain.SkillSource) bool {
	if current == nil || previous == nil {
		return current == previous
	}
	return current.Provider == previous.Provider && current.Namespace == previous.Namespace && current.Slug == previous.Slug &&
		current.Version == previous.Version && current.InstalledAt.Equal(previous.InstalledAt) && current.UpdatedAt.Equal(previous.UpdatedAt)
}

func sameSkillAssetSnapshot(current, previous domain.SkillDefinition) bool {
	return sameSkillAssetScope(current, previous) && current.Shared == previous.Shared &&
		sameSkillAssetSource(current.Source, previous.Source) && current.UpdatedAt.Equal(previous.UpdatedAt) &&
		slices.Equal(current.FileRefs, previous.FileRefs)
}

func (r *AssetsRepo) Skills() []domain.SkillDefinition {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	records, err := r.listAssets(ctx, assetKindSkill, "")
	if err != nil {
		return nil
	}
	skills := make([]domain.SkillDefinition, 0, len(records))
	for _, record := range records {
		skill, _, err := readSkillAsset(record)
		if err != nil {
			return nil
		}
		skills = append(skills, skill)
	}
	return skills
}

func (r *AssetsRepo) Skill(id string) (domain.SkillDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, skillAssetKey(id))
	if err != nil || !found {
		return domain.SkillDefinition{}, false
	}
	skill, _, err := readSkillAsset(record)
	return skill, err == nil
}

func (r *AssetsRepo) CreateSkill(skill domain.SkillDefinition) error {
	if skill.ID == "" || skill.Name == "" {
		return errors.New("skill id and name are required")
	}
	if skill.Content == "" {
		return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
			record, _, found, err := readSkillMutation(tx, skill.ID)
			if err != nil {
				return err
			}
			if found {
				return assetstore.ErrSkillExists
			}
			return writeSkillAsset(tx, record, skill, time.Time{})
		})
	}
	content := skill.Content
	skill.Content = ""
	return r.PutSkillSnapshot(skill, []assetstore.FileInput{{Path: "SKILL.md", Content: []byte(content)}}, true)
}

func (r *AssetsRepo) PutSkill(skill domain.SkillDefinition) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, current, _, err := readSkillMutation(tx, skill.ID)
		if err != nil {
			return err
		}
		return writeSkillAsset(tx, record, skill, current.UpdatedAt)
	})
}

func readSkillMutation(tx *assetCatalogMutation, id string) (assetCatalogRecord, domain.SkillDefinition, bool, error) {
	record, found, err := tx.read(skillAssetKey(id))
	if err != nil || !found {
		return record, domain.SkillDefinition{}, found, err
	}
	skill, _, err := readSkillAsset(record)
	return record, skill, true, err
}

func (r *AssetsRepo) SaveSkillMetadata(skill, previous domain.SkillDefinition) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, current, found, err := readSkillMutation(tx, skill.ID)
		if err != nil {
			return err
		}
		if !found || !sameSkillAssetScope(current, previous) {
			return assetstore.ErrChanged
		}
		skill.ID, skill.Files, skill.Content, skill.Source = current.ID, current.Files, current.Content, current.Source
		return writeSkillAsset(tx, record, skill, current.UpdatedAt)
	})
}

func (r *AssetsRepo) PutSkillSnapshot(skill domain.SkillDefinition, inputs []assetstore.FileInput, create bool) error {
	if skill.ID == "" || skill.Name == "" {
		return errors.New("skill id and name are required")
	}
	return r.writeSkillFiles(skill.ID, inputs, func(current domain.SkillDefinition, found bool) (domain.SkillDefinition, error) {
		if create && found {
			return skill, assetstore.ErrSkillExists
		}
		return skill, nil
	})
}

func (r *AssetsRepo) UpdateSkillSource(previous domain.SkillDefinition, next domain.SkillSource, files []assetstore.FileInput) error {
	return r.writeSkillFiles(previous.ID, files, func(current domain.SkillDefinition, found bool) (domain.SkillDefinition, error) {
		if !found || !sameSkillAssetScope(current, previous) || current.Source == nil || !sameSkillAssetSource(current.Source, previous.Source) {
			return current, assetstore.ErrChanged
		}
		current.Source = &next
		return current, nil
	})
}

func (r *AssetsRepo) DeleteSkill(id string) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, _, found, err := readSkillMutation(tx, id)
		if err != nil {
			return err
		}
		if !found {
			return errors.New("skill not found")
		}
		tx.delete(record.key)
		return nil
	})
}

func (r *AssetsRepo) PutSkillFiles(id string, inputs []assetstore.FileInput) error {
	return r.putScopedSkillFiles(id, nil, inputs)
}

func (r *AssetsRepo) PutSkillFilesForSnapshot(previous domain.SkillDefinition, inputs []assetstore.FileInput) error {
	return r.putScopedSkillFiles(previous.ID, &previous, inputs)
}

func (r *AssetsRepo) putScopedSkillFiles(id string, previous *domain.SkillDefinition, inputs []assetstore.FileInput) error {
	return r.writeSkillFiles(id, inputs, func(current domain.SkillDefinition, found bool) (domain.SkillDefinition, error) {
		return current, writableSkillFiles(current, found, previous)
	})
}

func writableSkillFiles(current domain.SkillDefinition, found bool, previous *domain.SkillDefinition) error {
	if previous != nil && (!found || !sameSkillAssetSnapshot(current, *previous)) || current.Source != nil {
		return assetstore.ErrChanged
	}
	if !found {
		return errors.New("skill not found")
	}
	return nil
}

func (r *AssetsRepo) writeSkillFiles(id string, inputs []assetstore.FileInput,
	transform func(domain.SkillDefinition, bool) (domain.SkillDefinition, error),
) (err error) {
	if len(inputs) == 0 {
		return errors.New("no Skill files to store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), packageAssetTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, skillAssetKey(id))
	if err != nil {
		return err
	}
	var current domain.SkillDefinition
	var prior []packageAssetFile
	if found {
		current, prior, err = readSkillAsset(record)
		if err != nil {
			return err
		}
	}
	if _, err := transform(current, found); err != nil {
		return err
	}
	files, staged, err := r.stagePackageAssetFiles(ctx, inputs, prior, skillPackageLimits)
	defer func() { r.discardPackageAssetStage(ctx, staged, err) }()
	if err != nil {
		return err
	}
	manifest, err := encodePackageAssetFiles(files)
	if err != nil {
		return err
	}
	return r.mutateAssets(ctx, func(tx *assetCatalogMutation) error {
		currentRecord, current, found, err := readSkillMutation(tx, id)
		if err != nil {
			return err
		}
		skill, err := transform(current, found)
		if err != nil {
			return err
		}
		currentRecord.files = manifest
		return writeSkillAsset(tx, currentRecord, skill, current.UpdatedAt)
	})
}

func (r *AssetsRepo) DeleteSkillFile(id, path string) error {
	return r.deleteScopedSkillFile(id, path, nil)
}

func (r *AssetsRepo) DeleteSkillFileForSnapshot(previous domain.SkillDefinition, path string) error {
	return r.deleteScopedSkillFile(previous.ID, path, &previous)
}

func (r *AssetsRepo) deleteScopedSkillFile(id, path string, previous *domain.SkillDefinition) error {
	if !validPackageAssetPath(path) {
		return errAssetPackageInvalid
	}
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, current, found, err := readSkillMutation(tx, id)
		if err != nil {
			return err
		}
		if err := writableSkillFiles(current, found, previous); err != nil {
			return err
		}
		files, err := decodePackageAssetFiles(record.files, skillPackageLimits)
		if err != nil {
			return err
		}
		record.files, err = encodePackageAssetFiles(slices.DeleteFunc(files, func(file packageAssetFile) bool { return file.Path == path }))
		if err != nil {
			return err
		}
		return writeSkillAsset(tx, record, current, current.UpdatedAt)
	})
}

func (r *AssetsRepo) SkillFileContent(id, path string) ([]byte, bool) {
	return r.scopedSkillFileContent(id, path, nil)
}

func (r *AssetsRepo) SkillFileContentForSnapshot(previous domain.SkillDefinition, path string) ([]byte, bool) {
	return r.scopedSkillFileContent(previous.ID, path, &previous)
}

func (r *AssetsRepo) scopedSkillFileContent(id, path string, previous *domain.SkillDefinition) ([]byte, bool) {
	if !validPackageAssetPath(path) {
		return nil, false
	}
	files, err := r.skillPackageContents(id, path, previous)
	data, found := files[path]
	return data, found && err == nil
}

func (r *AssetsRepo) SkillFileContents(id string) map[string][]byte {
	files, _ := r.skillPackageContents(id, "", nil)
	return files
}

func (r *AssetsRepo) SkillFileContentsForSnapshot(previous domain.SkillDefinition) (map[string][]byte, error) {
	return r.skillPackageContents(previous.ID, "", &previous)
}

func (r *AssetsRepo) skillPackageContents(id, path string, previous *domain.SkillDefinition) (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), packageAssetTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, skillAssetKey(id))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, assetstore.ErrChanged
	}
	current, files, err := readSkillAsset(record)
	if err != nil {
		return nil, err
	}
	if previous != nil && !sameSkillAssetSnapshot(current, *previous) {
		return nil, assetstore.ErrChanged
	}
	return r.readPackageAssetFiles(ctx, files, path)
}

func shareSkillInMutation(tx *assetCatalogMutation, id, projectID string) error {
	record, skill, found, err := readSkillMutation(tx, id)
	if err != nil || !found || skill.Shared || skill.ProjectID != "" && skill.ProjectID != projectID {
		return err
	}
	skill.Shared = true
	return writeSkillAsset(tx, record, skill, skill.UpdatedAt)
}
