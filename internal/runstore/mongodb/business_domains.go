// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const businessDomainEntries = "execution_business_domains"

// BusinessDomainsRepo stores the domain catalog that project assignments
// validate in the same MongoDB transaction.
type BusinessDomainsRepo struct {
	db *mongo.Database
}

func OpenBusinessDomainsRepo(ctx context.Context, db *mongo.Database) (*BusinessDomainsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &BusinessDomainsRepo{db: db}, nil
}

type businessDomainDoc struct {
	ID          string  `bson:"_id"`
	Name        string  `bson:"name"`
	Description string  `bson:"description"`
	Active      bool    `bson:"active"`
	ManagerIDs  []int64 `bson:"manager_ids"`
	ViewerIDs   []int64 `bson:"viewer_ids"`
	CreatedAtNS int64   `bson:"created_at_ns"`
	UpdatedAtNS int64   `bson:"updated_at_ns"`
}

func (doc businessDomainDoc) domain() domain.BusinessDomain {
	return domain.BusinessDomain{
		ID: doc.ID, Name: doc.Name, Description: doc.Description, Active: doc.Active,
		ManagerIDs: doc.ManagerIDs, ViewerIDs: doc.ViewerIDs,
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC(),
	}
}

func (r *BusinessDomainsRepo) BusinessDomains() ([]domain.BusinessDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(businessDomainEntries).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, err
	}
	var docs []businessDomainDoc
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]domain.BusinessDomain, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc.domain())
	}
	return out, nil
}

func (r *BusinessDomainsRepo) BusinessDomain(id string) (domain.BusinessDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc businessDomainDoc
	err := r.db.Collection(businessDomainEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.BusinessDomain{}, apperr.New(apperr.NotFound, "业务域不存在")
	}
	if err != nil {
		return domain.BusinessDomain{}, err
	}
	return doc.domain(), nil
}

func (r *BusinessDomainsRepo) PutBusinessDomain(item domain.BusinessDomain, expectedUpdatedAt *time.Time) error {
	item.ID, item.Name = strings.TrimSpace(item.ID), strings.TrimSpace(item.Name)
	if item.ID == "" || item.Name == "" {
		return apperr.New(apperr.Invalid, "业务域标识和名称不能为空")
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		current, err := lockBusinessDomain(ctx, r.db, item.ID)
		exists := err == nil
		if !exists && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		if expectedUpdatedAt == nil && exists || expectedUpdatedAt != nil && (!exists || !time.Unix(0, current.UpdatedAtNS).Equal(*expectedUpdatedAt)) {
			return struct{}{}, apperr.New(apperr.Conflict, "业务域配置已变化，请刷新后重试")
		}
		now := time.Now().UnixNano()
		doc := businessDomainDoc{
			ID: item.ID, Name: item.Name, Description: item.Description, Active: item.Active,
			ManagerIDs: item.ManagerIDs, ViewerIDs: item.ViewerIDs, CreatedAtNS: now, UpdatedAtNS: now,
		}
		collection := r.db.Collection(businessDomainEntries)
		if exists {
			doc.CreatedAtNS = current.CreatedAtNS
			doc.UpdatedAtNS = max(now, current.UpdatedAtNS+1)
			_, err = collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
		} else {
			_, err = collection.InsertOne(ctx, doc)
		}
		if mongo.IsDuplicateKeyError(err) {
			return struct{}{}, apperr.New(apperr.Conflict, "业务域标识或名称已存在")
		}
		return struct{}{}, err
	})
	return err
}

func lockBusinessDomain(ctx context.Context, db *mongo.Database, id string) (businessDomainDoc, error) {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	opts := options.FindOneAndUpdate().SetProjection(bson.D{
		{Key: "_id", Value: 1}, {Key: "active", Value: 1}, {Key: "created_at_ns", Value: 1}, {Key: "updated_at_ns", Value: 1},
	})
	var doc businessDomainDoc
	err := db.Collection(businessDomainEntries).FindOneAndUpdate(ctx, idFilter(id), update, opts).Decode(&doc)
	return doc, err
}
