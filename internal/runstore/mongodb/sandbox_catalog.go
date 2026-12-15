// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const sandboxCatalogEntries = "execution_sandboxes"

var _ assetstore.SandboxCatalog = (*AssetsRepo)(nil)
var _ assetstore.SandboxDeleteSnapshots = (*AssetsRepo)(nil)

type sandboxCatalogDoc struct {
	ID       string `bson:"_id"`
	Name     string `bson:"name"`
	Revision string `bson:"revision,omitempty"`
	Payload  []byte `bson:"payload"`
}

func (doc sandboxCatalogDoc) profile() (domain.SandboxProfile, error) {
	var profile domain.SandboxProfile
	if err := json.Unmarshal(doc.Payload, &profile); err != nil || profile.ID != doc.ID {
		return domain.SandboxProfile{}, errors.New("invalid MongoDB sandbox profile")
	}
	if strings.TrimSpace(profile.Driver) == domain.SandboxDriverLocal {
		profile = assetstore.NormalizeSandboxProfile(profile)
	}
	return profile, nil
}

func reservedSandboxID(id string) bool {
	return strings.EqualFold(strings.TrimSpace(id), domain.PlatformDefaultSandboxID)
}

func (r *AssetsRepo) IsReservedSandboxID(id string) (bool, error) {
	return reservedSandboxID(id), nil
}

func (r *AssetsRepo) Sandbox(id string) (domain.SandboxProfile, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	profile, found, _ := r.LookupWorkflowSandbox(ctx, id)
	return profile, found
}

func (r *AssetsRepo) LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	isDefault := reservedSandboxID(id)
	if isDefault {
		id = domain.PlatformDefaultSandboxID
	}
	var doc sandboxCatalogDoc
	err := r.db.Collection(sandboxCatalogEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if isDefault {
			return assetstore.GenericDockerSandbox(), true, nil
		}
		return domain.SandboxProfile{}, false, nil
	}
	if err != nil {
		return domain.SandboxProfile{}, false, err
	}
	profile, err := doc.profile()
	if err != nil {
		return domain.SandboxProfile{}, false, err
	}
	if isDefault {
		if profile.ProjectID != "" {
			// Project-owned legacy collisions cannot override a global profile.
			return assetstore.GenericDockerSandbox(), true, nil
		}
		profile.ProjectID, profile.Shared = "platform", true
	}
	return profile, true, nil
}

func (r *AssetsRepo) Sandboxes() []domain.SandboxProfile {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	rows, err := r.db.Collection(sandboxCatalogEntries).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}}))
	if err != nil {
		return []domain.SandboxProfile{}
	}
	var docs []sandboxCatalogDoc
	if err := rows.All(ctx, &docs); err != nil {
		return []domain.SandboxProfile{}
	}
	out := make([]domain.SandboxProfile, 0, len(docs)+1)
	for _, doc := range docs {
		if reservedSandboxID(doc.ID) {
			continue
		}
		if profile, err := doc.profile(); err == nil {
			out = append(out, profile)
		}
	}
	if profile, found, err := r.LookupWorkflowSandbox(ctx, domain.PlatformDefaultSandboxID); err == nil && found {
		out = append(out, profile)
	}
	return out
}

func (r *AssetsRepo) PutSandbox(profile domain.SandboxProfile) error {
	if strings.TrimSpace(profile.ID) == "" || strings.TrimSpace(profile.Name) == "" {
		return errors.New("sandbox id and name are required")
	}
	if reservedSandboxID(profile.ID) {
		if profile.ProjectID != "" && profile.ProjectID != "platform" {
			return fmt.Errorf("沙箱标识 %s 保留给平台默认沙箱", domain.PlatformDefaultSandboxID)
		}
		profile.ID, profile.ProjectID = domain.PlatformDefaultSandboxID, ""
	}
	if strings.TrimSpace(profile.Driver) == domain.SandboxDriverLocal {
		return errors.New("local 沙箱已移除，请改用 native 沙箱")
	}
	profile = assetstore.NormalizeSandboxProfile(profile)
	if err := domain.ValidateSandboxAssets(profile); err != nil {
		return err
	}
	payload, err := json.Marshal(profile)
	if err != nil {
		return err
	}
	doc := sandboxCatalogDoc{ID: profile.ID, Name: profile.Name, Revision: bson.NewObjectID().Hex(), Payload: payload}
	_, err = transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		if !reservedSandboxID(profile.ID) {
			var stored sandboxCatalogDoc
			if err := r.db.Collection(sandboxCatalogEntries).FindOne(ctx, idFilter(profile.ID)).Decode(&stored); err == nil {
				current, err := stored.profile()
				if err != nil {
					return struct{}{}, err
				}
				if current.ProjectID != "" && current.ProjectID != profile.ProjectID {
					return struct{}{}, apperr.New(apperr.Conflict, "沙箱标识已被其他项目使用")
				}
			} else if !errors.Is(err, mongo.ErrNoDocuments) {
				return struct{}{}, err
			}
		}
		_, err := r.db.Collection(sandboxCatalogEntries).ReplaceOne(ctx, idFilter(profile.ID), doc, options.Replace().SetUpsert(true))
		if mongo.IsDuplicateKeyError(err) {
			return struct{}{}, errWriteRace
		}
		return struct{}{}, err
	})
	return err
}

func (r *AssetsRepo) DeleteSandbox(id string) error {
	if reservedSandboxID(id) {
		return errors.New("默认运行沙箱不能删除；可编辑配置或新建其他沙箱")
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	result, err := r.db.Collection(sandboxCatalogEntries).DeleteOne(ctx, idFilter(id))
	if err == nil && result.DeletedCount == 0 {
		return apperr.New(apperr.NotFound, "sandbox not found")
	}
	return err
}

func (r *AssetsRepo) SandboxForDelete(ctx context.Context, id string) (assetstore.SandboxDeleteSnapshot, bool, error) {
	if reservedSandboxID(id) {
		profile, found, err := r.LookupWorkflowSandbox(ctx, id)
		return assetstore.SandboxDeleteSnapshot{Profile: profile}, found, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var doc sandboxCatalogDoc
	err := r.db.Collection(sandboxCatalogEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return assetstore.SandboxDeleteSnapshot{}, false, nil
	}
	if err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, err
	}
	profile, err := doc.profile()
	return assetstore.SandboxDeleteSnapshot{Profile: profile, Revision: doc.Revision}, err == nil, err
}

func (r *AssetsRepo) DeleteSandboxForSnapshot(ctx context.Context, snapshot assetstore.SandboxDeleteSnapshot) error {
	id := snapshot.Profile.ID
	if reservedSandboxID(id) {
		return errors.New("默认运行沙箱不能删除；可编辑配置或新建其他沙箱")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := idFilter(id)
	if snapshot.Revision == "" {
		// A row imported without a revision stops matching as soon as a
		// normal catalog write touches that ID.
		filter = append(filter, bson.E{Key: "revision", Value: bson.D{{Key: "$exists", Value: false}}})
	} else {
		filter = append(filter, bson.E{Key: "revision", Value: snapshot.Revision})
	}
	result, err := r.db.Collection(sandboxCatalogEntries).DeleteOne(ctx, filter)
	if err == nil && result.DeletedCount == 0 {
		return assetstore.ErrChanged
	}
	return err
}
