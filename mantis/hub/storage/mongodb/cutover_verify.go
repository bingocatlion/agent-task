// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// VerifyFrozenCatalog compares the authenticated archive with the current
// frozen source. It grants no write permission on the source or target.
func (s *Store) VerifyFrozenCatalog(ctx context.Context, credential string, archive RuntimeArchive) error {
	expected := archive.WriteFreeze
	if expected == nil || expected.Phase != tenantWriteFrozen || expected.SourceID == "" || expected.Tenant != archive.Tenant {
		return fault("SOURCE_MISMATCH", "The MongoDB backup has no identifiable source freeze.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	plans, err := readCatalogs()
	if err != nil {
		return err
	}
	if err := s.verifyFrozenSnapshot(ctx, credential, archive, plans); err != nil {
		return err
	}
	// Recheck the current epoch after walking the snapshot. A concurrent thaw
	// does not affect that old read view but must invalidate this verification.
	current, err := s.InspectTenantWriteFreeze(ctx, archive.Tenant, credential)
	if err != nil {
		return err
	}
	if current != *expected {
		return fault("SOURCE_MISMATCH", "The MongoDB source freeze changed during verification.")
	}
	return nil
}

func (s *Store) verifyFrozenSnapshot(ctx context.Context, credential string, archive RuntimeArchive, plans []migrationCatalog) error {
	metadataCtx := ctx // listCollections cannot run in the snapshot session.
	session, err := s.db.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return err
	}
	defer session.EndSession(ctx)
	ctx = mongo.NewSessionContext(ctx, session)
	_, catalog, err := s.snapshotLedger(ctx, plans)
	if err != nil {
		return err
	}
	if catalog.Version != archive.CatalogVersion || catalog.Version != len(plans) || session.SnapshotTime().IsZero() {
		return fault("SOURCE_MISMATCH", "The MongoDB backup and source catalog versions differ.")
	}
	if err := s.authorizeTenantFreeze(ctx, archive.Tenant, credential); err != nil {
		return err
	}
	state, err := s.tenantWriteState(ctx, archive.Tenant)
	if err != nil {
		return err
	}
	if state.Phase != tenantWriteFrozen {
		return fault("SOURCE_MISMATCH", "The MongoDB source tenant is no longer frozen.")
	}
	state.SourceID, err = s.verifyFreezeOrigin(ctx, metadataCtx, state)
	if err != nil {
		return err
	}
	if state.TenantWriteFreeze != *archive.WriteFreeze {
		return fault("SOURCE_MISMATCH", "The MongoDB backup belongs to a different source freeze.")
	}
	return s.requireFrozenCatalogDigest(ctx, plans, archive.Tenant, catalog.Version, archive.TenantSHA256)
}

func (s *Store) requireFrozenCatalogDigest(ctx context.Context, plans []migrationCatalog, tenant string, version int, expected string) error {
	digest := newTenantCatalogDigest(tenant)
	for _, name := range catalogSnapshotCollections(plans) {
		if err := s.digestSnapshotTenantRows(ctx, digest, name, tenant); err != nil {
			return err
		}
	}
	if digest.finish(version) != expected {
		return fault("SNAPSHOT_MISMATCH", "The authenticated MongoDB backup differs from the frozen tenant catalog.")
	}
	return nil
}

func (s *Store) digestSnapshotTenantRows(ctx context.Context, digest tenantCatalogDigest, name, tenant string) (err error) {
	key := "_id.tenant"
	if name == receiptItemCollection {
		key = "_id.receipt.tenant"
	}
	filter := bson.D{{Key: key, Value: tenant}}
	query := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
	cursor, err := s.db.Collection(name).Find(ctx, filter, query)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cursor.Close(ctx)) }()
	for cursor.Next(ctx) {
		selected, err := archiveRowTenant(name, cursor.Current)
		if err != nil {
			return err
		}
		if selected != tenant {
			return errors.New("MongoDB frozen source query returned a different tenant")
		}
		digest.add(name, cursor.Current)
	}
	return cursor.Err()
}
