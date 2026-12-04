// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type contentKeyID struct {
	Project projectID `bson:",inline"`
	KeyID   string    `bson:"key_id"`
}

type contentKeyDocument struct {
	ID  contentKeyID `bson:"_id"`
	Tag []byte       `bson:"tag"`
}

func bytesDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// verifyProjectContentKey compares the provisioned key to the committed project key tag.
func (s *Store) verifyProjectContentKey(ctx context.Context, name, namespace string, project projectID, key string, record bool) error {
	tag, err := s.contentKeys.VerificationTag(key, namespace+"\x00"+project.Project)
	if err != nil {
		return err
	}
	filter := bson.D{{Key: "_id", Value: contentKeyID{Project: project, KeyID: key}}}
	collection := s.db.Collection(name)
	var stored contentKeyDocument
	if record {
		if err := s.verifyRegisteredContentKeys(ctx, name, namespace, project); err != nil {
			return err
		}
		update := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "tag", Value: tag}}}}
		err = collection.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetUpsert(true).
			SetReturnDocument(options.After)).Decode(&stored)
	} else {
		err = collection.FindOne(ctx, filter).Decode(&stored)
	}
	if err != nil {
		return err
	}
	if !hmac.Equal(tag, stored.Tag) {
		return errors.New("the configured content key does not match the MongoDB project")
	}
	return nil
}

// verifyRegisteredContentKeys prevents a Hub with a partial keyring from registering
// a new key that another instance could not use alongside the history.
func (s *Store) verifyRegisteredContentKeys(ctx context.Context, name, namespace string, project projectID) error {
	rows, err := findRuntimeRows[contentKeyDocument](ctx, s.db.Collection(name), projectTaskFilter(project), options.Find())
	if err != nil {
		return err
	}
	scope := namespace + "\x00" + project.Project
	for _, row := range rows {
		tag, err := s.contentKeys.VerificationTag(row.ID.KeyID, scope)
		if err != nil || row.ID.Project != project || !hmac.Equal(tag, row.Tag) {
			return errors.New("the configured content keyring does not match the MongoDB project")
		}
	}
	return nil
}
