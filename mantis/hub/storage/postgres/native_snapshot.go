// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/hmac"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) DumpSnapshot(ctx context.Context, dsn string, archive io.Writer) (storage.SnapshotManifest, error) {
	return s.DumpSnapshotWithGraphs(ctx, dsn, archive, nil)
}

// DumpSnapshotWithGraphs holds a shared maintenance lock before choosing the
// database snapshot, through verification of the copied graph objects.
func (s *Schema) DumpSnapshotWithGraphs(ctx context.Context, dsn string, archive io.Writer, capture func([]storage.SnapshotFile) error) (storage.SnapshotManifest, error) {
	var manifest storage.SnapshotManifest
	err := s.withGraphMaintenanceConnection(ctx, false, func(conn *pgx.Conn) error {
		var err error
		manifest, err = s.dumpSnapshot(ctx, conn, dsn, archive, capture)
		return err
	})
	return manifest, err
}

func (s *Schema) dumpSnapshot(ctx context.Context, db transactionStarter, dsn string, archive io.Writer, capture func([]storage.SnapshotFile) error) (storage.SnapshotManifest, error) {
	var manifest storage.SnapshotManifest
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		state, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if state.Version == 0 || len(state.Pending) != 0 {
			return errors.New("initialize the PostgreSQL Hub and finish any pending migration before backup")
		}
		if state.Version >= knowledgeRetentionBatchVersion {
			if err := requireCompletedKnowledgeRetention(ctx, tx); err != nil {
				return err
			}
		}
		var snapshot string
		if err := tx.QueryRow(ctx, "SELECT pg_export_snapshot(),transaction_timestamp()").Scan(&snapshot, &manifest.CreatedAt); err != nil {
			return err
		}
		manifest.Engine, manifest.SchemaVersion = "postgres", state.Version
		if state.Version >= cutoverReturnVersion {
			cutover, err := readCutoverTarget(ctx, tx, state.Version)
			if err != nil {
				return err
			}
			if cutover.PostgresReturn != nil && cutover.PostgresReturn.Phase == "frozen" {
				manifest.PostgresReturn = cutover.PostgresReturn
				manifest.ReturnSeal = cutover.ReturnSeal
			}
		}
		manifest.Files, err = graphSnapshotMembers(ctx, tx, state.Version)
		if err != nil {
			return err
		}
		manifest.ContentKeys, err = snapshotContentKeys(ctx, tx, state.Version)
		if err != nil {
			return err
		}
		if err := runNative(ctx, dsn, "pg_dump", nil, archive, "--format=custom", "--schema=mantis", "--no-owner", "--no-privileges", "--snapshot="+snapshot); err != nil {
			return err
		}
		if capture != nil {
			return capture(manifest.Files)
		}
		return nil
	})
	manifest.CreatedAt = manifest.CreatedAt.UTC()
	return manifest, err
}

func snapshotContentKeys(ctx context.Context, db catalog, version int) ([]storage.SnapshotContentKey, error) {
	if version < planStagingVersion {
		return nil, nil
	}
	rows, err := db.Query(ctx, `SELECT DISTINCT tenant_id,key_id,encode(verification_tag,'hex')
		FROM mantis.plan_content_keys ORDER BY 1,2,3`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[storage.SnapshotContentKey])
}

func (s *Schema) CheckSnapshotKeys(keys []storage.SnapshotContentKey) error {
	if len(keys) == 0 {
		return nil
	}
	ring, err := s.contentKeys()
	if err != nil {
		return err
	}
	for _, key := range keys {
		expected, decodeErr := hex.DecodeString(key.Tag)
		actual, tagErr := ring.VerificationTag(key.ID, "mantis-postgres-plan/v1:"+key.Tenant)
		if decodeErr != nil || tagErr != nil || !hmac.Equal(expected, actual) {
			return errors.New("the supplied content keyring does not match the backup")
		}
	}
	return nil
}

type graphSnapshotMember struct {
	storage.SnapshotFile
	project string
}

func graphSnapshotMembers(ctx context.Context, db catalog, version int) ([]storage.SnapshotFile, error) {
	members, err := graphSnapshotMembersWithProjects(ctx, db, version)
	if err != nil || len(members) == 0 {
		return nil, err
	}
	files := make([]storage.SnapshotFile, len(members))
	for i, member := range members {
		files[i] = member.SnapshotFile
	}
	return files, nil
}

func graphSnapshotMembersWithProjects(ctx context.Context, db catalog, version int) ([]graphSnapshotMember, error) {
	if version < repositoryGraphVersion {
		return nil, nil
	}
	rows, err := db.Query(ctx, `SELECT DISTINCT tenant_id,project_id,repository_id,object_sha256,object_bytes
		FROM mantis.repository_graph_snapshots ORDER BY 1,2,3,4,5`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []graphSnapshotMember
	for rows.Next() {
		var ref storage.RuntimeRepositoryRef
		var file storage.SnapshotFile
		if err := rows.Scan(&ref.Tenant, &ref.Project, &ref.RepositoryID, &file.SHA256, &file.Size); err != nil {
			return nil, err
		}
		file.Path = "graphs/" + runtimeGraphDirectory(ref) + "/" + file.SHA256 + ".json"
		if len(files) > 0 && files[len(files)-1].Path == file.Path {
			return nil, errors.New("PostgreSQL snapshot graph size references disagree")
		}
		files = append(files, graphSnapshotMember{SnapshotFile: file, project: ref.Project})
	}
	slices.SortFunc(files, func(a, b graphSnapshotMember) int { return strings.Compare(a.Path, b.Path) })
	return files, rows.Err()
}

func (s *Schema) OpenSnapshotGraph(ctx context.Context, file storage.SnapshotFile) (io.ReadCloser, error) {
	if err := s.requireGraphBlobs(); err != nil {
		return nil, err
	}
	return s.graphBlobs.Open(ctx, path.Base(path.Dir(file.Path)), file.SHA256)
}

func emptySnapshotTarget(ctx context.Context, db catalog) error {
	var exists bool
	if err := db.QueryRow(ctx, "SELECT to_regnamespace('mantis') IS NOT NULL").Scan(&exists); err != nil {
		return err
	}
	if exists {
		return errors.New("PostgreSQL restore requires a destination without a mantis schema")
	}
	return nil
}

func (s *Schema) CheckSnapshotTarget(ctx context.Context) error {
	return emptySnapshotTarget(ctx, s.pool)
}

func (s *Schema) RestoreNativeSnapshot(ctx context.Context, dsn, archive string, manifest storage.SnapshotManifest, graphs []storage.SnapshotFile) error {
	if manifest.SchemaVersion < 1 || manifest.SchemaVersion > len(s.scripts) {
		return errors.New("backup PostgreSQL schema version is outside this binary's migration history")
	}
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return connectionFailure(ctx, err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", migrationLock).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("PostgreSQL restore cannot run during another restore or migration")
	}
	if err := emptySnapshotTarget(ctx, conn); err != nil {
		return err
	}
	var database string
	if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&database); err != nil {
		return err
	}
	if err := s.loadNativeSnapshot(ctx, dsn, archive, database, manifest, graphs); err != nil {
		return err
	}
	state, err := s.inspect(ctx, conn)
	if err != nil {
		return fmt.Errorf("restored database failed migration audit: %w", err)
	}
	if state.Version != manifest.SchemaVersion || len(state.Pending) != 0 {
		return errors.New("restored PostgreSQL schema does not match the backup manifest")
	}
	objects, err := graphSnapshotMembers(ctx, conn, manifest.SchemaVersion)
	if err != nil {
		return err
	}
	if !slices.Equal(objects, graphs) {
		return errors.New("restored PostgreSQL graph references do not match the backup manifest")
	}
	keys, err := snapshotContentKeys(ctx, conn, manifest.SchemaVersion)
	if err != nil {
		return err
	}
	if !slices.Equal(keys, manifest.ContentKeys) {
		return errors.New("restored PostgreSQL content key requirements do not match the backup manifest")
	}
	return nil
}
