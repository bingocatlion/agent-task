// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

// The lock covers graph objects owned by this database, across its Hub processes.
const graphMaintenanceLock int64 = 0x4d616e7469730002

func lockGraphUse(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared($1)", graphMaintenanceLock)
	return err
}

func lockGraphCleanup(ctx context.Context, tx pgx.Tx) error {
	var locked bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", graphMaintenanceLock).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return graphMaintenanceBusy()
	}
	return nil
}

func graphMaintenanceBusy() error {
	return claimFault("CONFLICT", "Graph maintenance is busy. Retry after the active graph operation or backup finishes.")
}

// withGraphMaintenanceConnection keeps the graph lock through multiple transactions.
// Backup acquires its shared lock before choosing a repeatable-read snapshot.
func (s *Schema) withGraphMaintenanceConnection(ctx context.Context, exclusive bool, consume func(*pgx.Conn) error) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return connectionFailure(ctx, err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	if exclusive {
		var locked bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", graphMaintenanceLock).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return graphMaintenanceBusy()
		}
	} else if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock_shared($1)", graphMaintenanceLock); err != nil {
		return err
	}
	return consume(conn)
}

type runtimeGraphCandidate struct {
	repository string
	file       graphblob.Candidate
}

func (s *Schema) RetainRuntimeKnowledge(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeKnowledgeRetention) (storage.RuntimeKnowledgeRetentionResult, error) {
	var out storage.RuntimeKnowledgeRetentionResult
	if err := validateMemoryFileRetention(key, in.MemoryFileRetentionInput); err != nil {
		return out, err
	}
	if in.BlobMinAgeHours < 1 || in.BlobMinAgeHours > 24*365*100 {
		return out, claimFault("VALIDATION", "Supply a positive graph object age.")
	}
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return out, claimFault("VALIDATION", "Supply a valid knowledge retention request ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if in.Apply {
		return s.applyRuntimeKnowledgeRetention(ctx, key, token, in)
	}
	err := taskTransaction(ctx, s.pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		if err := lockGraphUse(ctx, tx); err != nil {
			return err
		}
		_, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
		if err != nil {
			return err
		}
		candidates, err := s.expiredRuntimeGraphObjects(ctx, tx, key, now.Add(-time.Duration(in.BlobMinAgeHours)*time.Hour), in.Limit)
		if err != nil {
			return err
		}
		out.GraphObjects = len(candidates)
		out.FileVersions, err = retainRuntimeFileVersions(ctx, tx, key, in.MemoryFileRetentionInput, now)
		return err
	})
	return out, keyedCommandError(in.RequestID, err)
}

func (s *Schema) expiredRuntimeGraphObjects(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, cutoff time.Time, limit int) ([]runtimeGraphCandidate, error) {
	rows, err := tx.Query(ctx, `SELECT id FROM mantis.repository_bindings WHERE tenant_id=$1 AND project_id=$2 ORDER BY id`, key.Tenant, key.Project)
	if err != nil {
		return nil, err
	}
	repositories, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(repositories) == 0 {
		return nil, err
	}
	if err := s.requireGraphBlobs(); err != nil {
		return nil, err
	}
	var out []runtimeGraphCandidate
	for _, repository := range repositories {
		ref := storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repository}
		directory := runtimeGraphDirectory(ref)
		files, err := s.graphBlobs.List(ctx, directory)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if !file.ModifiedAt().Before(cutoff) {
				continue
			}
			referenced, err := runtimeGraphReferenced(ctx, tx, ref, file.ContentDigest())
			if err != nil {
				return nil, err
			}
			if !referenced {
				out = append(out, runtimeGraphCandidate{repository: repository, file: file})
				if len(out) == limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}

func runtimeGraphReferenced(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, digest string) (bool, error) {
	if digest == "" {
		return false, nil
	}
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.repository_graph_snapshots
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND object_sha256=$4)`,
		ref.Tenant, ref.Project, ref.RepositoryID, digest).Scan(&exists)
	return exists, err
}
