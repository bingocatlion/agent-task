// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"errors"
	"time"
)

var scyllaMySQLRunnerHistoryManifest = []reverseManifestRelation{
	{"runners", "id:s name:s status:s os:s arch:s runner_version:s native_sandbox_available:b labels:j max_concurrency:i run_limit:i owner_user_id:i shared_project_ids:j login_model_catalogs:j session_token_hash:s session_expires_at:d runtimes:j last_seen_at:d created_at:d updated_at:d allow_privileged_sandbox:b", "id", ""},
	{"runner_tasks", "id:s runner_id:s provider:s status:s lease_owner:s lease_until:d desired_state:s attempt:i max_attempts:i payload:j created_at:d updated_at:d", "id", ""},
	{"runner_task_events", "task_id:s seq:i type:s data:s ts:d ts_exact_utc:s", "task_id, seq", ""},
}

func scyllaMySQLRunnerHistoryRelations() []mysqlReverseRelation {
	return mysqlReverseRelationsFor(scyllaMySQLRunnerHistoryManifest)
}

// BindScyllaMySQLRunnerHistoryRows uses the same ordering and column codecs
// as the independent MySQL Runner history readback.
func BindScyllaMySQLRunnerHistoryRows(binding []string, rows []MySQLReverseStageRow) (string, map[string]int, []MySQLReverseStageRow, error) {
	return bindMySQLReverseStageRows(scyllaMySQLRunnerHistoryRelations(), binding, rows)
}

func NewScyllaMySQLRunnerHistoryRow(table string, cells map[string]any) (MySQLReverseStageRow, error) {
	if table == "runner_task_events" {
		clock, ok := cells["ts_exact_utc"].(string)
		legacy, legacyOK := cells["ts"].(time.Time)
		instant, err := time.Parse(time.RFC3339Nano, clock)
		if !ok || !legacyOK || len(clock) > 30 || err != nil ||
			instant.UTC().Format(time.RFC3339Nano) != clock || !instant.Truncate(time.Microsecond).Equal(legacy) {
			return MySQLReverseStageRow{}, errors.New("ScyllaDB Runner history requires a complete exact event clock")
		}
	}
	return newMySQLReverseStageRow(scyllaMySQLRunnerHistoryRelations(), table, cells)
}
