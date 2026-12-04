// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"context"
	"crypto/hmac"
	"errors"
	"io"
	"io/fs"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// CheckCatalogRestoreContent checks the supplied content keys and archived graph
// envelopes before the caller opens its target database.
func CheckCatalogRestoreContent(ctx context.Context, archive io.ReaderAt, size int64, keys *storage.ContentKeyring,
	openGraph func(storage.SnapshotFile) (io.ReadCloser, error)) error {
	bundle, err := zip.NewReader(archive, size)
	if err != nil {
		return err
	}
	for _, member := range bundle.File {
		switch member.Name {
		case graphKeyCollection + ".bson":
			err = verifyRestoredContentTags(ctx, member, keys, graphContentNamespace)
		case planContentKeyCollection + ".bson":
			err = verifyRestoredContentTags(ctx, member, keys, planContentNamespace)
		}
		if err != nil {
			return err
		}
	}
	protection := &Store{contentKeys: keys}
	return visitRestoredGraphReferences(ctx, archive, size, func(row graphSnapshotDocument) error {
		_, err := protection.readArchivedGraph(row, openGraph)
		return err
	})
}

func verifyRestoredContentTags(ctx context.Context, file *zip.File, keys *storage.ContentKeyring, namespace func(projectID) string) error {
	return walkSnapshotDocuments(ctx, file, func(raw bson.Raw) error {
		var row contentKeyDocument
		if err := bson.Unmarshal(raw, &row); err != nil {
			return err
		}
		if keys == nil {
			return errors.New("MongoDB restore requires the source content keyring")
		}
		project := row.ID.Project
		tag, err := keys.VerificationTag(row.ID.KeyID, namespace(project)+"\x00"+project.Project)
		if err != nil || !hmac.Equal(tag, row.Tag) {
			return errors.New("MongoDB restore content key does not match the archived project")
		}
		return nil
	})
}

// RestoreCatalogGraphObjects installs the verified graph ciphertext before
// publishing the restored database. Matching existing objects are reused.
func (s *Store) RestoreCatalogGraphObjects(ctx context.Context, archive io.ReaderAt, size int64,
	openGraph func(storage.SnapshotFile) (io.ReadCloser, error)) error {
	return visitRestoredGraphReferences(ctx, archive, size, func(row graphSnapshotDocument) error {
		return s.restoreCatalogGraphObject(ctx, row, openGraph)
	})
}

// CheckRestoredCatalogGraphs verifies that the selected graph volume is usable.
func (s *Store) CheckRestoredCatalogGraphs(ctx context.Context, archive io.ReaderAt, size int64) error {
	return visitRestoredGraphReferences(ctx, archive, size, func(row graphSnapshotDocument) error {
		if err := s.requireGraphObjects(); err != nil {
			return err
		}
		raw, err := s.openGraphBlob(ctx, row)
		clear(raw)
		return err
	})
}

func (s *Store) restoreCatalogGraphObject(ctx context.Context, row graphSnapshotDocument,
	openGraph func(storage.SnapshotFile) (io.ReadCloser, error)) (err error) {
	if err := s.requireGraphObjects(); err != nil {
		return err
	}
	guard, err := s.lockGraphProject(ctx, row.ID.Repository.Scope, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, guard.Close()) }()
	repository := graphBlobDirectory(row.ID.Repository)
	present, err := s.graphBlobs.Open(ctx, repository, row.Object.Digest)
	if err == nil {
		_, err := readVerifiedGraphEnvelope(present, row.Object)
		return err
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	sealed, err := s.readArchivedGraph(row, openGraph)
	if err != nil {
		return err
	}
	return s.graphBlobs.Put(ctx, repository, row.Object.Digest, sealed)
}

func (s *Store) readArchivedGraph(row graphSnapshotDocument, openGraph func(storage.SnapshotFile) (io.ReadCloser, error)) ([]byte, error) {
	if s.contentKeys == nil {
		return nil, errors.New("MongoDB graph restore requires the source content keyring")
	}
	input, err := openGraph(snapshotGraphFile(row))
	if err != nil {
		return nil, err
	}
	sealed, err := readVerifiedGraphEnvelope(input, row.Object)
	if err != nil {
		return nil, err
	}
	raw, err := s.decryptGraphEnvelope(row, sealed)
	clear(raw)
	if err != nil {
		return nil, errors.New("MongoDB graph restore content key could not authenticate an archived object")
	}
	return sealed, nil
}

func visitRestoredGraphReferences(ctx context.Context, archive io.ReaderAt, size int64, visit func(graphSnapshotDocument) error) error {
	bundle, err := zip.NewReader(archive, size)
	if err != nil {
		return err
	}
	for _, member := range bundle.File {
		if member.Name == graphSnapshotCollection+".bson" {
			return walkSnapshotDocuments(ctx, member, func(raw bson.Raw) error {
				var row graphSnapshotDocument
				if err := bson.Unmarshal(raw, &row); err != nil {
					return err
				}
				if err := validateGraphSnapshot(row.ID, row); err != nil {
					return err
				}
				return visit(row)
			})
		}
	}
	return nil
}
