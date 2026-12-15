// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"github.com/gocql/gocql"
)

// RunnerSchedulingCursor resumes a bounded walk over the Runner directory.
// Zero restarts the walk, allowing earlier inserts to be found next round.
type RunnerSchedulingCursor struct {
	bucket int
	after  string
}

// ReadSchedulingRunnerIDs uses index entries only as hints. Admission and
// Worker claiming will check the live registry and ticket authority.
func (r *RunnersRepo) ReadSchedulingRunnerIDs(ctx context.Context, cursor RunnerSchedulingCursor) ([]string, RunnerSchedulingCursor, error) {
	const pageSize, bucketsPerPage = 32, 8
	query := "SELECT runner_id FROM " + r.scopes + " WHERE scope = ? AND bucket = ? AND runner_id > ? LIMIT ?"
	out := make([]string, 0, pageSize)
	for range bucketsPerPage {
		limit := pageSize - len(out)
		rows := r.session.QueryWithContext(ctx, query, runnerInventoryScope, cursor.bucket, cursor.after, limit).
			Consistency(gocql.LocalQuorum).Iter()
		var id string
		count := 0
		for rows.Scan(&id) {
			cursor.after = id
			count++
			if validRunnerID(id) {
				out = append(out, id)
			}
		}
		if err := rows.Close(); err != nil {
			return nil, cursor, err
		}
		if count == limit {
			return out, cursor, nil
		}
		cursor.bucket++
		cursor.after = ""
		if cursor.bucket == runnerInventoryBuckets {
			return out, RunnerSchedulingCursor{}, nil
		}
	}
	return out, cursor, nil
}
