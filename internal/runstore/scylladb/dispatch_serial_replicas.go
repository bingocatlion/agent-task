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

func (p dispatchSerialReplicaPolicy) AddHosts(hosts []*gocql.HostInfo) {
	if bulk, ok := p.HostSelectionPolicy.(interface{ AddHosts([]*gocql.HostInfo) }); ok {
		bulk.AddHosts(hosts)
		return
	}
	for _, host := range hosts {
		p.AddHost(host)
	}
}

func (p dispatchSerialReplicaPolicy) Pick(query gocql.ExecutableQuery) gocql.NextHost {
	next := p.HostSelectionPolicy.Pick(query)
	read, ok := query.(*gocql.Query)
	if !ok || read.GetConsistency() != gocql.LocalSerial ||
		read.Context().Value(dispatchSerialReplicaKey{}) != true {
		return next
	}
	return dispatchSerialReplicaOrder(next, p.IsLocal)
}

func dispatchSerialReplicaOrder(next gocql.NextHost, isLocal func(*gocql.HostInfo) bool) gocql.NextHost {
	// The driver keeps the token order for serial queries even when replica
	// shuffling is enabled. Its vnode replica map can list the same host more
	// than once. Rotate distinct coordinators and let the usual local fallback
	// supply an alternate when a duplicate occupied a replica slot.
	var replicas [3]gocql.SelectedHost
	var pending gocql.SelectedHost
	count := 0
	include := func(host gocql.SelectedHost) {
		info := host.Info()
		for _, earlier := range replicas[:count] {
			other := earlier.Info()
			if info == other || info.HostID() == other.HostID() ||
				info.ConnectAddress().Equal(other.ConnectAddress()) && info.Port() == other.Port() {
				return
			}
		}
		replicas[count] = host
		count++
	}
	replicaSlots := 0
	for replicaSlots < len(replicas) {
		host := next()
		if host == nil || host.Token() == nil {
			pending = host
			break
		}
		replicaSlots++
		include(host)
	}
	for count < replicaSlots {
		host := pending
		if host == nil {
			host = next()
		}
		if host == nil || !isLocal(host.Info()) {
			pending = host
			break
		}
		pending = nil
		include(host)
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
		if pending != nil {
			host := pending
			pending = nil
			return host
		}
		return next()
	}
}
