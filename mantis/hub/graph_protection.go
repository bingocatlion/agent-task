// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage/sqlite"
)

const graphProtectionSchema = 34
const maxGraphEnvelope = codeindex.MaxArtifactBytes + 128

type graphRowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type graphObject struct {
	digest string
	bytes  int64
}

var errGraphProtectionPending = errors.New("the Hub requires graph object encryption migration before serving")

func graphObjectFor(ctx context.Context, q graphRowReader, repo, digest string) (graphObject, error) {
	row, err := sqlite.ReadGraphObject(ctx, q, repo, digest)
	return graphObject{digest: row.Digest, bytes: row.Bytes}, err
}

func graphByteDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func graphBinding(repo, digest string) ([]byte, error) {
	return json.Marshal([]string{"graph-blob/v1", repo, digest})
}

func (s *Store) readGraphBytes(ctx context.Context, repo, digest string, size, maximum int64) ([]byte, error) {
	if size <= 0 || size > maximum || !validID(repo) || !canonicalSnapshotDigest(digest) {
		return nil, errors.New("invalid graph object metadata")
	}
	file, err := s.graphBlobs.Open(ctx, repo, digest)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, size+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	if int64(len(raw)) != size || graphByteDigest(raw) != digest {
		return nil, errors.New("graph object does not match its stored size and checksum")
	}
	return raw, nil
}

func (s *Store) openProtectedGraph(ctx context.Context, p hubContentProtection, ref RepositoryRef, contentDigest string, size int64, object graphObject) ([]byte, error) {
	if size <= 0 || size > codeindex.MaxArtifactBytes || !canonicalSnapshotDigest(contentDigest) || object.digest == contentDigest {
		return nil, errors.New("invalid protected graph reference")
	}
	sealed, err := s.readGraphBytes(ctx, ref.RepositoryID, object.digest, object.bytes, maxGraphEnvelope)
	if err != nil {
		return nil, err
	}
	binding, err := graphBinding(ref.RepositoryID, contentDigest)
	if err != nil {
		return nil, err
	}
	raw, err := p.keys.Open(p.namespace, ref.Project, binding, sealed)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != size || graphByteDigest(raw) != contentDigest {
		return nil, errors.New("decrypted graph does not match its published content checksum")
	}
	return raw, nil
}

func (s *Store) writeGraphObject(ctx context.Context, tx *sql.Tx, p hubContentProtection, ref RepositoryRef, digest string, raw []byte, legacy bool) error {
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return err
	}
	binding, err := graphBinding(ref.RepositoryID, digest)
	if err != nil {
		return err
	}
	sealed, err := p.keys.Seal(p.namespace, ref.Project, binding, raw)
	if err != nil {
		return err
	}
	physical := graphByteDigest(sealed)
	if err := s.graphBlobs.Put(ctx, ref.RepositoryID, physical, sealed); err != nil {
		return err
	}
	return sqlite.PutGraphObject(ctx, tx, ref.RepositoryID, digest, sqlite.GraphObject{Digest: physical, Bytes: int64(len(sealed))}, legacy)
}

func (s *Store) publishGraphObject(ctx context.Context, tx *sql.Tx, ref RepositoryRef, input GraphArtifactInput) error {
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return err
	}
	object, err := graphObjectFor(ctx, tx, ref.RepositoryID, input.ContentSHA256)
	if errors.Is(err, sql.ErrNoRows) {
		return s.writeGraphObject(ctx, tx, p, ref, input.ContentSHA256, input.Artifact, false)
	}
	if err != nil {
		return err
	}
	if _, err := s.openProtectedGraph(ctx, p, ref, input.ContentSHA256, int64(len(input.Artifact)), object); err == nil {
		return nil
	}
	// Republish only from bytes already checked against the content digest.
	// A backup that captured the previous pointer may still be reading it.
	return s.writeGraphObject(ctx, tx, p, ref, input.ContentSHA256, input.Artifact, false)
}

func (s *Store) graphProtectionReady(ctx context.Context) error {
	pending, err := sqlite.GraphProtectionPending(ctx, s.db)
	if err == nil && pending {
		return errGraphProtectionPending
	}
	return err
}

func (s *Store) migrateGraphProtection(ctx context.Context) error {
	if err := s.graphProtectionReady(ctx); !errors.Is(err, errGraphProtectionPending) {
		return err
	}
	_, err := withGraphMaintenance(ctx, s, func() (struct{}, error) {
		for {
			rewritten, err := inTx(ctx, s.db, func(tx *sql.Tx) (bool, error) {
				return s.migrateNextGraphObject(ctx, tx)
			})
			if err != nil || !rewritten {
				return struct{}{}, err
			}
		}
	})
	return err
}

func (s *Store) migrateNextGraphObject(ctx context.Context, tx *sql.Tx) (bool, error) {
	// Finish a previously committed conversion before staging another object.
	record, err := sqlite.FindLegacyGraphCleanup(ctx, tx)
	if err == nil {
		return true, s.completeGraphMigration(ctx, tx, record.Ref, record.Digest, record.Size, graphObject{digest: record.Object.Digest, bytes: record.Object.Bytes})
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	record, err = sqlite.FindUnprotectedGraph(ctx, tx)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	raw, err := s.readGraphBytes(ctx, record.Ref.RepositoryID, record.Digest, record.Size, codeindex.MaxArtifactBytes)
	if err != nil {
		return false, err
	}
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return false, err
	}
	return true, s.writeGraphObject(ctx, tx, p, record.Ref, record.Digest, raw, true)
}

func (s *Store) completeGraphMigration(ctx context.Context, tx *sql.Tx, ref RepositoryRef, digest string, size int64, object graphObject) error {
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return err
	}
	if _, err := s.openProtectedGraph(ctx, p, ref, digest, size, object); err != nil {
		raw, legacyErr := s.readGraphBytes(ctx, ref.RepositoryID, digest, size, codeindex.MaxArtifactBytes)
		if legacyErr != nil {
			return errors.Join(err, legacyErr)
		}
		return s.writeGraphObject(ctx, tx, p, ref, digest, raw, true)
	}
	if err := s.graphBlobs.Remove(ctx, ref.RepositoryID, digest); err != nil {
		return err
	}
	return sqlite.ClearLegacyGraphCleanup(ctx, tx, ref.RepositoryID, digest)
}
