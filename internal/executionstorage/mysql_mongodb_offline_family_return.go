// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"agentflow/internal/domain"
)

// WithMySQLMongoOfflineFamilyBaseline retains the original frozen MySQL
// instance lock until the independent return candidate finishes committing.
// It only admits the exact, bound v3 family source and its settled evidence.
func WithMySQLMongoOfflineFamilyBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	if consume == nil {
		return errors.New("offline settled family baseline requires an exact source and candidate binding")
	}
	return withMySQLMongoBoundedFamilyBaseline(ctx, source, intent, "", consume)
}

// WithMySQLMongoFamilyHandoffBaseline uses the dedicated, explicitly named
// source reader while the original instance remains durably frozen and locked.
func WithMySQLMongoFamilyHandoffBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, sourceReader string,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	if sourceReader == "" || consume == nil {
		return errors.New("MongoDB family handoff requires the exact original MySQL source reader")
	}
	return withMySQLMongoBoundedFamilyBaseline(ctx, source, intent, sourceReader, consume)
}

func withMySQLMongoBoundedFamilyBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, sourceReader string,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	if intent.BatchID == "" || !migrationDigestPattern.MatchString(intent.CandidateSHA256) {
		return errors.New("offline settled family baseline requires an exact source and candidate binding")
	}
	history := MySQLMongoOfflineHistory{SettledFamilies: true}
	return withFrozenMySQLMongoProjectExportSession(ctx, source, intent.ProjectID, intent.IdentitySHA256, intent.ExportSHA256, false, history,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			checkBinding := func(ctx context.Context) error {
				if err := checkMySQLMongoSourceAccount(ctx, conn); err != nil {
					return err
				}
				if sourceReader != "" {
					var actual string
					if err := conn.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&actual); err != nil || actual != sourceReader {
						return errors.New("MongoDB family handoff requires the exact original MySQL source reader")
					}
				}
				return checkMySQLMongoHandoffBinding(ctx, conn, intent)
			}
			if err := checkBinding(ctx); err != nil {
				return err
			}
			var uuid string
			if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&uuid); err != nil || !mysqlReverseServerUUID.MatchString(uuid) {
				return errors.New("could not verify the pinned original MySQL server UUID")
			}
			workspaceRows, runnerCounts, err := readMySQLOfflineFamilyRunnerEvidence(ctx, conn, snapshot)
			if err != nil {
				return err
			}
			if err := checkMySQLMongoBoundedSourceScope(ctx, conn, snapshot, runnerCounts); err != nil {
				return err
			}
			baseline, err := readMySQLReverseBaseline(ctx, conn)
			if err != nil {
				return err
			}
			if sourceReader != "" {
				verifyFence := checkFence
				checkFence = func(ctx context.Context) error {
					if err := checkBinding(ctx); err != nil {
						return err
					}
					return verifyFence(ctx)
				}
			}
			return consume(uuid, snapshot, append(baseline, workspaceRows...), checkFence)
		})
}

func readMySQLOfflineFamilyRunnerEvidence(ctx context.Context, conn *sql.Conn, snapshot MySQLMongoProjectSnapshot) ([]MySQLReverseStageRow, map[string]int, error) {
	const maxEvidence = 8192
	runs := make(map[string]string)
	runners := make(map[string]bool)
	for _, root := range snapshot.Roots {
		var scope domain.TelemetryContext
		if err := json.Unmarshal(root.Root.Run.ExecutionContext, &scope); err != nil {
			return nil, nil, errors.New("offline settled family has invalid original Runner scope")
		}
		runs[root.Root.Run.ID] = scope.ExecutionRunnerID
		if scope.ExecutionRunnerID != "" {
			runners[scope.ExecutionRunnerID] = true
		}
	}
	registry, err := conn.QueryContext(ctx, "SELECT id FROM runners ORDER BY CAST(id AS BINARY)")
	if err != nil {
		return nil, nil, err
	}
	var runnerCount int
	for registry.Next() {
		var id string
		if err := registry.Scan(&id); err != nil || !runners[id] {
			registry.Close()
			return nil, nil, errors.New("offline settled family contains an unrelated Runner registration")
		}
		runnerCount++
	}
	err = registry.Err()
	registry.Close()
	if err != nil {
		return nil, nil, err
	}
	rows, err := conn.QueryContext(ctx, `SELECT id, runner_id, provider, status, lease_owner, lease_until IS NOT NULL,
		desired_state, attempt, max_attempts, created_at, updated_at,
		JSON_UNQUOTE(JSON_EXTRACT(payload, '$.runId')),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.action')), 'null'), ''),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.workspace')), 'null'), '')
		FROM runner_tasks ORDER BY CAST(id AS BINARY)`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var evidence []MySQLReverseStageRow
	for rows.Next() {
		var id, runner, status, run, action, workspace string
		var provider, owner, desiredState sql.NullString
		var attempt, maxAttempts sql.NullInt64
		var created, updated sql.NullTime
		var leased bool
		if err := rows.Scan(&id, &runner, &provider, &status, &owner, &leased, &desiredState, &attempt, &maxAttempts,
			&created, &updated, &run, &action, &workspace); err != nil {
			return nil, nil, err
		}
		if len(evidence) == maxEvidence || !safeMySQLMigrationRunnerPathID(id) || runner == "" ||
			runs[run] != runner || leased || owner.String != "" || len(workspace) > 1024 || len(action) > 128 ||
			(status != domain.RunnerTaskSuccess && status != domain.RunnerTaskFailed && status != domain.RunnerTaskCanceled) {
			return nil, nil, errors.New("offline settled family has inexact or unbounded Runner workspace evidence")
		}
		// Preserve the closure evidence. Runner secrets, live registration and
		// unrelated provider execution payloads cannot enter a return candidate.
		payload, err := json.Marshal(map[string]string{"runId": run, "action": action, "workspace": workspace})
		if err != nil {
			return nil, nil, err
		}
		row, err := NewMySQLReverseStageRowForFormat(MongoMySQLReverseOfflineFamilyFormat, reverseMongoFamilyRunnerEvidence.name,
			map[string]any{"id": id, "runner_id": runner, "provider": mySQLOfflineNullable(provider.Valid, provider.String),
				"status": status, "lease_owner": mySQLOfflineNullable(owner.Valid, owner.String), "lease_until": nil,
				"desired_state": mySQLOfflineNullable(desiredState.Valid, desiredState.String),
				"attempt":       mySQLOfflineNullable(attempt.Valid, attempt.Int64), "max_attempts": mySQLOfflineNullable(maxAttempts.Valid, maxAttempts.Int64),
				"created_at": mySQLOfflineNullable(created.Valid, created.Time), "updated_at": mySQLOfflineNullable(updated.Valid, updated.Time),
				"payload": json.RawMessage(payload)})
		if err != nil {
			return nil, nil, err
		}
		evidence = append(evidence, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return evidence, map[string]int{"runners": runnerCount, "runner_tasks": len(evidence)}, nil
}

func mySQLOfflineNullable[T any](valid bool, value T) any {
	if !valid {
		return nil
	}
	return value
}
