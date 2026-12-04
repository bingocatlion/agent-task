// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// A database transaction stays open while pg_restore emits SQL. Closing the
// stream before COMMIT rolls back the archive if either tool or a check fails.
func (s *Schema) loadNativeSnapshot(ctx context.Context, dsn, archive, database string, manifest storage.SnapshotManifest, graphs []storage.SnapshotFile) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	input, output := io.Pipe()
	finished := make(chan error, 1)
	go func() {
		err := s.writeNativeRestore(ctx, output, archive, database, manifest, graphs)
		_ = output.CloseWithError(err)
		finished <- err
	}()
	err := runNative(ctx, dsn, "psql", input, nil, "--no-psqlrc", "--quiet", "--set=ON_ERROR_STOP=1", "--file=-")
	_ = input.Close()
	cancel()
	renderErr := <-finished
	if err != nil {
		return fmt.Errorf("PostgreSQL archive transaction or manifest validation failed: %w", err)
	}
	return renderErr
}

func (s *Schema) writeNativeRestore(ctx context.Context, output io.Writer, archive, database string, manifest storage.SnapshotManifest, graphs []storage.SnapshotFile) error {
	if _, err := fmt.Fprintf(output, `BEGIN;
SELECT 1 / ((encode(convert_to(current_database(),'UTF8'),'hex')='%s' AND to_regnamespace('mantis') IS NULL)::int);
`, hex.EncodeToString([]byte(database))); err != nil {
		return err
	}
	restore := exec.CommandContext(ctx, "pg_restore", "--exit-on-error", "--no-owner", "--no-privileges", "--file=-", archive)
	restore.Stdout = output
	if err := restore.Run(); err != nil {
		return fmt.Errorf("render PostgreSQL backup archive: %w", err)
	}
	if err := s.writeSnapshotChecks(output, manifest, graphs); err != nil {
		return err
	}
	// An isolated restore keeps staged data and fences, with a new identity so
	// it cannot inherit a source's authorization for the original target.
	if manifest.SchemaVersion >= cutoverActivationVersion {
		if _, err := io.WriteString(output, `
UPDATE mantis.cutover_target_stage SET target_id=gen_random_uuid(),
    target_database_oid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database());
`); err != nil {
			return err
		}
	} else if manifest.SchemaVersion >= cutoverIdentityVersion {
		if _, err := io.WriteString(output, "\nUPDATE mantis.cutover_target_stage SET target_id=gen_random_uuid();\n"); err != nil {
			return err
		}
	}
	if manifest.SchemaVersion >= mongoCutoverActivationVersion {
		if _, err := io.WriteString(output, `
DO $$
DECLARE
    protected TEXT;
BEGIN
    IF EXISTS (SELECT 1 FROM mantis.cutover_target_stage WHERE mongo_seal IS NOT NULL) THEN
        FOR protected IN SELECT c.relname`+cutoverRelations+` LOOP
            IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass(format('mantis.%I',protected))
                    AND tgname='mantis_staged_write_fence') THEN
                EXECUTE format('CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
                    ON mantis.%I FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write()',protected);
            END IF;
        END LOOP;
    END IF;
END;
$$;
`); err != nil {
			return err
		}
	}
	_, err := io.WriteString(output, "\nCOMMIT;\n")
	return err
}

func snapshotRowsCheck(w io.Writer, query string, rows []string) error {
	slices.Sort(rows)
	_, err := fmt.Fprintf(w, `SELECT 1 / ((
		encode(sha256(convert_to(COALESCE(string_agg(item,chr(10) ORDER BY item COLLATE "C"),''),'UTF8')),'hex')='%s'
	)::int) FROM (%s) AS verified(item);
`, credentialDigest(strings.Join(rows, "\n")), query)
	return err
}

func (s *Schema) writeSnapshotChecks(w io.Writer, manifest storage.SnapshotManifest, graphs []storage.SnapshotFile) error {
	ledger := make([]string, 0, manifest.SchemaVersion)
	for index, migration := range s.scripts[:manifest.SchemaVersion] {
		ledger = append(ledger, fmt.Sprintf("%d %s %s applied", index+1, migration.Filename, migration.SHA256))
	}
	if err := snapshotRowsCheck(w, `SELECT version::text||' '||filename||' '||sha256||' '||state FROM mantis.schema_migrations`, ledger); err != nil {
		return err
	}
	if manifest.SchemaVersion >= knowledgeRetentionBatchVersion {
		if err := snapshotRowsCheck(w, `SELECT 'pending' FROM mantis.knowledge_retention_batches`, nil); err != nil {
			return err
		}
	}
	if manifest.SchemaVersion >= repositoryGraphVersion {
		rows := make([]string, 0, len(graphs))
		for _, graph := range graphs {
			rows = append(rows, fmt.Sprintf("%s %d", graph.Path, graph.Size))
		}
		if err := snapshotRowsCheck(w, `SELECT DISTINCT 'graphs/repo_'||encode(sha256(
			convert_to(tenant_id,'UTF8')||decode('00','hex')||convert_to(project_id,'UTF8')||decode('00','hex')||
			convert_to(repository_id,'UTF8')),'hex')||'/'||object_sha256||'.json '||object_bytes::text
			FROM mantis.repository_graph_snapshots`, rows); err != nil {
			return err
		}
	}
	if manifest.SchemaVersion >= planStagingVersion {
		rows := make([]string, 0, len(manifest.ContentKeys))
		for _, key := range manifest.ContentKeys {
			rows = append(rows, key.Tenant+" "+key.ID+" "+key.Tag)
		}
		if err := snapshotRowsCheck(w, `SELECT DISTINCT tenant_id||' '||key_id||' '||encode(verification_tag,'hex')
			FROM mantis.plan_content_keys`, rows); err != nil {
			return err
		}
	}
	if err := writeReturnSnapshotChecks(w, manifest); err != nil {
		return err
	}
	return writeReturnSealChecks(w, manifest)
}

func writeReturnSnapshotChecks(w io.Writer, manifest storage.SnapshotManifest) error {
	if manifest.SchemaVersion < cutoverReturnVersion {
		if manifest.PostgresReturn != nil {
			return errors.New("the PostgreSQL backup version does not support a return cutover marker")
		}
		return nil
	}
	var returnRows []string
	if frozen := manifest.PostgresReturn; frozen != nil {
		if frozen.Phase != "frozen" {
			return errors.New("invalid PostgreSQL return cutover phase in backup manifest")
		}
		returnRows = append(returnRows, fmt.Sprintf("%s %s %s %d %s %s", frozen.TargetID, frozen.Tenant,
			frozen.CutoverID, frozen.Epoch, frozen.ChangedAt.UTC().Format("2006-01-02T15:04:05.000000Z"), hex.EncodeToString([]byte(frozen.Actor))))
	}
	return snapshotRowsCheck(w, `SELECT return_source_id::text||' '||tenant_id||' '||return_id||' '||return_epoch::text||' '||
		to_char(return_changed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')||' '||encode(convert_to(return_actor,'UTF8'),'hex')
		FROM mantis.cutover_target_stage WHERE return_phase='frozen'`, returnRows)
}

func writeReturnSealChecks(w io.Writer, manifest storage.SnapshotManifest) error {
	if manifest.SchemaVersion < cutoverReturnSealVersion && manifest.ReturnSeal == nil {
		return nil
	}
	var rows []string
	if seal := manifest.ReturnSeal; seal != nil {
		if manifest.SchemaVersion < cutoverReturnSealVersion || manifest.PostgresReturn == nil || seal.SealedAt.IsZero() {
			return errors.New("invalid PostgreSQL return seal in backup manifest")
		}
		rows = append(rows, fmt.Sprintf("%s %s %s %s %s %s", seal.TargetID, seal.SourceSHA256, seal.TargetSHA256,
			seal.WitnessSHA256, seal.SealedAt.UTC().Format("2006-01-02T15:04:05.000000Z"), hex.EncodeToString([]byte(seal.SealedBy))))
	}
	return snapshotRowsCheck(w, `SELECT (return_seal->>'target_id')||' '||(return_seal->>'source_sha256')||' '||
		(return_seal->>'target_sha256')||' '||(return_seal->>'witness_sha256')||' '||(return_seal->>'sealed_at')||' '||
		encode(convert_to(return_seal->>'sealed_by','UTF8'),'hex')
		FROM mantis.cutover_target_stage WHERE return_seal IS NOT NULL`, rows)
}
