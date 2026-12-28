// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

var errCutoverOrdinarySealClock = errors.New("ScyllaDB execution return cannot prove the original native dispatch seal clocks")

// A native seal has no Run and no application timestamp. Its CQL cell write
// time records when the final sealed state was stored.
type cutoverOrdinarySealClock struct {
	Address     string     `json:"address"`
	Operation   gocql.UUID `json:"operation"`
	WriteMicros int64      `json:"writeMicros"`
}

func captureCutoverOrdinarySeal(row ScyllaMySQLReverseNativeRow, seals map[string]gocql.UUID, deps *cutoverFamilyDependencies) error {
	if row.text("command_state") != commandSealed || len(row.cell("mysql_dispatch_origin")) != 0 {
		return nil
	}
	project, address := row.text("project_id"), row.text("command_id")
	id, err := runIDForCommand(project, row.text("dispatch_key"))
	op := row.cell("operation_id")
	if err != nil || id != runIDPrefix+address || len(op) != len(gocql.UUID{}) || gocql.UUID(op) == (gocql.UUID{}) ||
		seals[address] != (gocql.UUID{}) || row.number("command_version") < 1 || row.text("lease_owner") != "" ||
		row.number("lease_until_ms") != 0 || row.number("lease_generation") != 0 {
		return errCutoverOrdinarySealClock
	}
	for _, column := range []string{"fingerprint", "run_status", "run_payload", "run_header", "worker_claim", "fixed_admission",
		"native_script", "native_approval", "native_checkpoint", "native_cleanup", "family_handoff"} {
		if len(row.cell(column)) != 0 {
			return errCutoverOrdinarySealClock
		}
	}
	seals[address] = gocql.UUID(op)
	deps.projects[project] = true
	return nil
}

func bindCutoverOrdinarySealClocks(clocks []cutoverOrdinarySealClock, seals map[string]gocql.UUID) (string, error) {
	if len(clocks) != len(seals) {
		return "", errCutoverOrdinarySealClock
	}
	if len(clocks) == 0 {
		return "", nil
	}
	for i, clock := range clocks {
		if clock.Operation == (gocql.UUID{}) || seals[clock.Address] != clock.Operation ||
			clock.WriteMicros <= 0 || time.UnixMicro(clock.WriteMicros).UTC().Year() > 9999 ||
			i > 0 && clocks[i-1].Address >= clock.Address {
			return "", errCutoverOrdinarySealClock
		}
	}
	return hashMySQLScyllaReport(clocks)
}

func (target *mySQLScyllaTarget) readCutoverOrdinarySealClocks(ctx context.Context, seals map[string]gocql.UUID) ([]cutoverOrdinarySealClock, string, error) {
	if len(seals) == 0 {
		return nil, "", nil
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, runCommandTable)
	query := "SELECT command_id,command_state,operation_id,WRITETIME(command_state) FROM " + table
	iter := target.runs.query(ctx, query).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	clocks := make([]cutoverOrdinarySealClock, 0, len(seals))
	var address, state string
	var operation gocql.UUID
	var clock reverseSourceCell
	for iter.Scan(&address, &state, &operation, &clock) {
		want, exists := seals[address]
		if !exists {
			continue
		}
		if state != commandSealed || operation != want || len(clock.data) != 8 {
			return nil, "", errors.Join(errCutoverOrdinarySealClock, iter.Close())
		}
		clocks = append(clocks, cutoverOrdinarySealClock{Address: address, Operation: operation,
			WriteMicros: int64(binary.BigEndian.Uint64(clock.data))})
	}
	if err := iter.Close(); err != nil {
		return nil, "", errors.Join(errCutoverOrdinarySealClock, err)
	}
	slices.SortFunc(clocks, func(a, b cutoverOrdinarySealClock) int { return strings.Compare(a.Address, b.Address) })
	digest, err := bindCutoverOrdinarySealClocks(clocks, seals)
	return clocks, digest, err
}
