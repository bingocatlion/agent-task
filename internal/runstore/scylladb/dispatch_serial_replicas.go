// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"math/rand/v2"

	"github.com/gocql/gocql"
)

type dispatchSerialReplicaKey struct{}

func withDispatchSerialReplicas(ctx context.Context) context.Context {
	return context.WithValue(ctx, dispatchSerialReplicaKey{}, true)
}

type dispatchSerialReplicaPolicy struct {
	gocql.HostSelectionPolicy
}

func (p dispatchSerialReplicaPolicy) Pick(query gocql.ExecutableQuery) gocql.NextHost {
	next := p.HostSelectionPolicy.Pick(query)
	read, ok := query.(*gocql.Query)
	if !ok || read.GetConsistency() != gocql.LocalSerial ||
		read.Context().Value(dispatchSerialReplicaKey{}) != true {
		return next
	}

	// The driver keeps the token order for serial queries even when replica
	// shuffling is enabled. Spread these hot fixed-dispatch reads among the
	// first three live local replicas without changing consistency or fallback.
	var replicas [3]gocql.SelectedHost
	var fallback gocql.SelectedHost
	count := 0
	for count < len(replicas) {
		host := next()
		if host == nil || host.Token() == nil {
			fallback = host
			break
		}
		replicas[count] = host
		count++
	}
	start := 0
	if count > 1 {
		start = rand.IntN(count)
	}
	index := 0
	return func() gocql.SelectedHost {
		if index < count {
			host := replicas[(start+index)%count]
			index++
			return host
		}
		if fallback != nil {
			host := fallback
			fallback = nil
			return host
		}
		return next()
	}
}
