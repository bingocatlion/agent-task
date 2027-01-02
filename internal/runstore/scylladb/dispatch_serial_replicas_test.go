// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"net"
	"testing"

	"github.com/gocql/gocql"
)

type serialReplicaTestToken string

func (token serialReplicaTestToken) String() string { return string(token) }
func (token serialReplicaTestToken) Less(other gocql.Token) bool {
	return token.String() < other.String()
}

type serialReplicaTestHost struct {
	info  gocql.HostInfo
	token gocql.Token
}

func (host *serialReplicaTestHost) Info() *gocql.HostInfo { return &host.info }
func (host *serialReplicaTestHost) Token() gocql.Token    { return host.token }
func (host *serialReplicaTestHost) Mark(error)            {}

func TestDispatchSerialReplicaOrder(t *testing.T) {
	newHost := func(id, address, dc string, replica bool) *serialReplicaTestHost {
		host := &serialReplicaTestHost{info: (gocql.HostInfoBuilder{
			HostId: id, ConnectAddress: net.ParseIP(address), Port: 9042, DataCenter: dc,
		}).Build()}
		if replica {
			host.token = serialReplicaTestToken("ring-token")
		}
		return host
	}
	first := newHost("first", "127.0.0.1", "local", true)
	second := newHost("second", "127.0.0.2", "local", true)
	alternate := newHost("third", "127.0.0.3", "local", false)
	remote := newHost("remote", "127.0.0.4", "remote", false)
	local := func(host *gocql.HostInfo) bool { return host.DataCenter() == "local" }

	t.Run("duplicate vnode entries yield distinct local coordinators", func(t *testing.T) {
		next := dispatchSerialReplicaOrder(serialReplicaTestIterator(first, first, second, alternate, remote), local)
		expected := map[gocql.SelectedHost]bool{first: true, second: true, alternate: true}
		for range len(expected) {
			host := next()
			if !expected[host] {
				t.Fatal("the rotated prefix repeated a coordinator or lost the local alternate")
			}
			delete(expected, host)
		}
		if next() != remote || next() != nil {
			t.Fatal("the rest of the original fallback sequence was not preserved")
		}
	})
	t.Run("a single replica keeps precedence over fallback", func(t *testing.T) {
		next := dispatchSerialReplicaOrder(serialReplicaTestIterator(first, alternate, remote), local)
		if next() != first || next() != alternate || next() != remote || next() != nil {
			t.Fatal("a fallback displaced the only available replica")
		}
	})
	t.Run("a remote fallback does not fill a duplicate local slot", func(t *testing.T) {
		next := dispatchSerialReplicaOrder(serialReplicaTestIterator(first, first, remote), local)
		if next() != first || next() != remote || next() != nil {
			t.Fatal("a remote fallback displaced the local coordinator")
		}
	})
}

func serialReplicaTestIterator(hosts ...gocql.SelectedHost) gocql.NextHost {
	return func() gocql.SelectedHost {
		if len(hosts) == 0 {
			return nil
		}
		host := hosts[0]
		hosts = hosts[1:]
		return host
	}
}
