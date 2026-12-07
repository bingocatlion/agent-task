// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"path/filepath"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

// Options supplies shared content protection and storage for graph artifacts.
type Options struct {
	ContentKeyFile string
	GraphBlobDir   string
	InstanceID     string
}

func (s *Store) TaskClaims() storage.TaskClaims { return s }

func (s *Store) TaskLeases() storage.TaskLeases { return s }

func (s *Store) TaskReviews() storage.TaskReviews { return s }

// Open connects the native task adapter after checking replica set capabilities.
func Open(ctx context.Context, uri, database string) (*Store, error) {
	return OpenWithOptions(ctx, uri, database, Options{})
}

// OpenWithOptions connects the adapter with the configured shared content store.
func OpenWithOptions(ctx context.Context, uri, database string, cfg Options) (*Store, error) {
	store := Store{instanceID: cfg.InstanceID, writeAdmission: true}
	if store.instanceID != "" && !identifier.MatchString(store.instanceID) {
		return nil, errors.New("MongoDB migration instance ID is invalid")
	}
	if cfg.GraphBlobDir != "" {
		if cfg.ContentKeyFile == "" {
			return nil, errors.New("MongoDB graph storage requires an explicit shared content keyring")
		}
		dir, err := filepath.Abs(cfg.GraphBlobDir)
		if err != nil {
			return nil, err
		}
		store.graphBlobs = graphblob.Local{Directory: dir}
	}
	if cfg.ContentKeyFile != "" {
		keys, err := storage.LoadContentKeys(cfg.ContentKeyFile)
		if err != nil {
			return nil, err
		}
		store.contentKeys = keys
	}
	client, probe, err := connectMongo(ctx, uri, database)
	if err != nil {
		return nil, err
	}
	if probe.MaxWireVersion >= mongoProjectEventBulkWireVersion {
		store.enableProjectEventBulk()
	}
	store.db = client.Database(database, options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	return &store, nil
}

// Close releases the adapter's client and server sessions.
func (s *Store) Close(ctx context.Context) error {
	if err := s.db.Client().Disconnect(ctx); err != nil {
		return probeError(ctx, "MongoDB client shutdown failed")
	}
	return nil
}

// PrepareTaskCollections applies and audits the native task catalog migration.
func (s *Store) PrepareTaskCollections(ctx context.Context) error {
	_, err := s.Migrate(ctx)
	return err
}

// BootstrapRuntimeOwner creates the tenant owner and key atomically.
func (s *Store) BootstrapRuntimeOwner(ctx context.Context, tenant, credential string) error {
	if !identifier.MatchString(tenant) || len(credential) < 16 {
		return fault("VALIDATION", "Supply a tenant and a valid Owner credential.")
	}
	metadataCtx := ctx // The collection UUID is not available inside a MongoDB transaction.
	digest := digestCredential(credential)
	const owner = "owner"
	_, err := runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (bool, error) {
		if s.writeAdmission {
			gate, err := s.readMongoReturnGate(ctx)
			if err != nil {
				return false, err
			}
			if gate.Reservation != nil {
				active, err := s.readMongoReturnActivation(ctx)
				if err != nil {
					return false, err
				}
				if active == nil || active.Reservation.Tenant != tenant {
					return false, mongoReturnReserved()
				}
				id, err := s.freezeSourceID(metadataCtx)
				if err != nil {
					return false, err
				}
				if err := authorizeMongoReturnBootstrap(gate.Reservation, active, tenant, id); err != nil {
					return false, err
				}
			}
			_, exists, err := s.readTenantWriteLane(ctx, mongoWriteLaneID{Tenant: tenant})
			if err != nil {
				return false, err
			}
			if exists {
				if err := s.authorizeTenantFreeze(ctx, tenant, credential); err != nil {
					return false, err
				}
				_, err := s.tenantWriteState(ctx, tenant)
				return err == nil, err
			}
			gate, err = s.lockMongoReturnGate(ctx)
			if err != nil {
				return false, err
			}
			if gate.Reservation != nil {
				return false, mongoReturnReserved()
			}
		}
		id := agentID{Tenant: tenant, Actor: owner}
		var identity struct {
			BootstrapDigest string `bson:"bootstrap_digest"`
		}
		err := s.db.Collection(agentCollection).FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: id}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "owner", Value: true}, {Key: "active", Value: true},
				{Key: "name", Value: "Owner"}, {Key: "bootstrap_digest", Value: digest}}}},
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&identity)
		if err != nil {
			return false, err
		}
		if identity.BootstrapDigest != digest {
			return false, fault("FORBIDDEN", "The configured Owner does not match the existing tenant.")
		}
		_, err = s.db.Collection(credentialCollection).UpdateOne(ctx, bson.D{{Key: "_id", Value: credentialID{Tenant: tenant, Digest: digest}}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "actor", Value: owner}, {Key: "active", Value: true},
				{Key: "owner_key", Value: true}, {Key: "channel", Value: storage.CredentialChannelBoth}}}}, options.UpdateOne().SetUpsert(true))
		if err == nil && s.writeAdmission {
			err = s.initializeTenantWriteLanes(ctx, tenant)
		}
		return err == nil, err
	})
	return err
}

// CreateRuntimeProject establishes the project write fence and cursor root.
func (s *Store) CreateRuntimeProject(ctx context.Context, key storage.ProjectKey, credential, unblockOn string) (storage.RuntimeProject, error) {
	return s.CreateRuntimeProjectWithReceipt(ctx, key, credential, storage.ProjectCreationCommand{
		Project: storage.RuntimeProject{ID: key.Project, UnblockOn: unblockOn},
	})
}

func (s *Store) CreateRuntimeProjectWithReceipt(ctx context.Context, key storage.ProjectKey, credential string, cmd storage.ProjectCreationCommand) (storage.RuntimeProject, error) {
	var empty storage.RuntimeProject
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || cmd.Project.ID != key.Project ||
		(cmd.Project.UnblockOn != "done" && cmd.Project.UnblockOn != "review") {
		return empty, fault("VALIDATION", "Supply a valid project and dependency policy.")
	}
	return runTenantMutationWithContendedReceipt(ctx, s, tenantWriteScope(key.Tenant), cmd.RequestID, func(ctx context.Context, _ bool) (storage.RuntimeProject, error) {
		actor, err := s.fenceActor(ctx, key.Tenant, key.Project, credential)
		if err != nil {
			return storage.RuntimeProject{}, err
		}
		if !actor.Owner {
			return storage.RuntimeProject{}, fault("FORBIDDEN", "Owner access is required.")
		}
		return cmd.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func() (storage.RuntimeProject, error) {
			_, err := s.db.Collection(projectCollection).InsertOne(ctx, projectState{ID: keyForProject(key), UnblockOn: cmd.Project.UnblockOn})
			if mongo.IsDuplicateKeyError(err) {
				return empty, fault("CONFLICT", "Project already exists.")
			}
			if err != nil || cmd.RequestID == "" {
				return cmd.Project, err
			}
			project, err := s.fenceLeaseProject(ctx, key)
			if err != nil {
				return empty, err
			}
			return cmd.Project, s.appendLeaseEvent(ctx, &project, "", actor.ID, "project_created", "active")
		})
	})
}
