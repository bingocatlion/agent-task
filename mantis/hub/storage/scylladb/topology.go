// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"strconv"
)

type member struct {
	ID, DataCenter, Rack string
}

func validateTopology(writeDC string, development bool, members []member) (int, error) {
	seen := make(map[string]struct{}, len(members))
	racks := make(map[string]struct{})
	for _, host := range members {
		if host.DataCenter != writeDC {
			return 0, errors.New("ScyllaDB reports a member outside the configured write data center")
		}
		if _, duplicate := seen[host.ID]; host.ID == "" || host.Rack == "" || duplicate {
			return 0, errors.New("ScyllaDB reports incomplete or duplicate member metadata")
		}
		seen[host.ID] = struct{}{}
		racks[host.Rack] = struct{}{}
	}
	if development && len(members) != 1 {
		return 0, errors.New("ScyllaDB development mode requires exactly one member")
	}
	if !development && len(members) < 3 {
		return 0, errors.New("ScyllaDB team topology requires at least three members in the write data center")
	}
	return len(racks), nil
}

func validateReplication(writeDC string, development bool, members int, durable bool, replication map[string]string, initialTablets *int) (int, error) {
	if initialTablets != nil {
		return 0, errors.New("ScyllaDB keyspace must use vnodes for the migration ledger and tenant LWT")
	}
	strategy := replication["class"]
	if !durable || len(replication) != 2 || (strategy != "NetworkTopologyStrategy" && strategy != "org.apache.cassandra.locator.NetworkTopologyStrategy") {
		return 0, errors.New("ScyllaDB keyspace requires durable writes and replication limited to the write data center")
	}
	factor, err := strconv.Atoi(replication[writeDC])
	if err != nil || factor > members || (development && factor != 1) || (!development && factor < 3) {
		return 0, errors.New("ScyllaDB keyspace replication factor does not match the candidate topology")
	}
	return factor, nil
}
