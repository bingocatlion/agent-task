// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// populateRunIndex runs only before the explicit v8 catalog receipt is sealed.
// The token-ordered scan is bounded by query pages and is never used by the API.
// A retry may restage the same index rows without changing source data.
func (db catalogDB) populateRunIndex(ctx context.Context) error {
	runs := runProjectionRepo(db.session, db.keyspace)
	group, scanCtx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	query := "SELECT command_id FROM " + runs.table
	iter := runs.query(scanCtx, query).Consistency(gocql.LocalQuorum).PageSize(128).Iter()
	var address string
	for scanCtx.Err() == nil && iter.Scan(&address) {
		id := address
		group.Go(func() error {
			return runs.backfillRunIndex(scanCtx, id)
		})
	}
	scanErr := iter.Close()
	if err := group.Wait(); err != nil {
		return err
	}
	if scanErr != nil {
		return scanErr
	}
	return ctx.Err()
}

func (r *RunsRepo) backfillRunIndex(ctx context.Context, address string) error {
	const attempts = 8
	for range attempts {
		command, err := r.readCommand(ctx, address)
		if errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return nil
		}
		if err != nil || command.state != commandActive {
			return err
		}
		header, err := encodeRunHeader(command.run)
		if err != nil {
			return err
		}
		query := "UPDATE " + r.table + " SET run_header = ? WHERE command_id = ? IF command_version = ? AND run_header = null"
		applied, writeErr := r.cas(ctx, query, header, address, command.version)
		if writeErr == nil && applied {
			return r.stageRunIndex(ctx, command)
		}

		// Either another upgrader populated the same header, the command
		// changed, or the write is still unconfirmed. Compare to the exact
		// command version used to derive the bytes.
		var state string
		var version int64
		var currentHeader []byte
		query = "SELECT command_state, command_version, run_header FROM " + r.table + " WHERE command_id = ?"
		err = r.query(ctx, query, address).Consistency(gocql.LocalSerial).Scan(&state, &version, &currentHeader)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		if state == commandDeleted || state == commandSealed {
			return nil
		}
		if state != commandActive {
			return errors.New("invalid ScyllaDB run command state during index backfill")
		}
		if version != command.version {
			continue
		}
		if bytes.Equal(currentHeader, header) {
			return r.stageRunIndex(ctx, command)
		}
		if len(currentHeader) != 0 {
			return errors.New("ScyllaDB run header conflicts with the authoritative graph")
		}
		if writeErr != nil {
			return writeErr
		}
	}
	return errors.New("ScyllaDB run changed repeatedly during index backfill")
}
