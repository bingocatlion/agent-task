// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestTopologyRejectsPeersOutsideWriteDataCenter(t *testing.T) {
	members := []member{{ID: "a", DataCenter: "west", Rack: "rack1"}, {ID: "b", DataCenter: "west", Rack: "rack2"}, {ID: "c", DataCenter: "east", Rack: "rack3"}}
	if _, err := validateTopology("west", false, members); err == nil {
		t.Fatal("the candidate topology admitted a remote data center")
	}
}

func TestTenantQueueGroupNormalizesContactEndpoints(t *testing.T) {
	base := Config{Hosts: []string{"DB.Example", "2001:db8:0:0::1"}, Port: 9142, DataCenter: "west", Keyspace: "mantis"}
	peer := base
	peer.Hosts = []string{"2001:db8::1", " db.example ", "db.example"}
	if base.tenantQueueGroup() != peer.tenantQueueGroup() {
		t.Fatal("equivalent endpoint configurations did not share admission")
	}
	for _, other := range []Config{
		{Hosts: []string{"other.example"}, Port: 9142, DataCenter: "west", Keyspace: "mantis"},
		{Hosts: base.Hosts, Port: 9042, DataCenter: "west", Keyspace: "mantis"},
		{Hosts: base.Hosts, Port: 9142, DataCenter: "east", Keyspace: "mantis"},
		{Hosts: base.Hosts, Port: 9142, DataCenter: "west", Keyspace: "mantis_alt"},
	} {
		if base.tenantQueueGroup() == other.tenantQueueGroup() {
			t.Fatal("independent backend configurations shared admission")
		}
	}
}

func TestTopologySeparatesLoopbackAndTeamCandidates(t *testing.T) {
	local := member{ID: "a", DataCenter: "west", Rack: "rack1"}
	if racks, err := validateTopology("west", true, []member{local}); err != nil || racks != 1 {
		t.Fatalf("expected a single development member, got %d, %v", racks, err)
	}
	if _, err := validateTopology("west", false, []member{local}); err == nil {
		t.Fatal("a single member passed the team topology gate")
	}
	team := []member{local, {ID: "b", DataCenter: "west", Rack: "rack2"}, {ID: "c", DataCenter: "west", Rack: "rack2"}}
	if racks, err := validateTopology("west", false, team); err != nil || racks != 2 {
		t.Fatalf("expected three members and two reported racks, got %d racks, %v", racks, err)
	}
	team[2].ID = local.ID
	if _, err := validateTopology("west", false, team); err == nil {
		t.Fatal("a duplicate member inflated the node count")
	}
}

func TestKeyspaceRequiresDurableReplicationInFixedDataCenter(t *testing.T) {
	single := map[string]string{"class": "NetworkTopologyStrategy", "west": "1"}
	if factor, err := validateReplication("west", true, 1, true, single, nil); err != nil || factor != 1 {
		t.Fatalf("expected RF 1 for development, got %d, %v", factor, err)
	}
	team := map[string]string{"class": "org.apache.cassandra.locator.NetworkTopologyStrategy", "west": "3"}
	if factor, err := validateReplication("west", false, 3, true, team, nil); err != nil || factor != 3 {
		t.Fatalf("expected RF 3 for team, got %d, %v", factor, err)
	}
	if _, err := validateReplication("west", false, 3, false, team, nil); err == nil {
		t.Fatal("keyspace disabled durable writes")
	}
	if _, err := validateReplication("west", false, 2, true, team, nil); err == nil {
		t.Fatal("keyspace requested more replicas than the topology reports")
	}
	team["east"] = "1"
	if _, err := validateReplication("west", false, 4, true, team, nil); err == nil {
		t.Fatal("keyspace replicates outside the fixed data center")
	}
}

func TestScyllaRejectsTabletKeyspaceWhenInitialCountIsZero(t *testing.T) {
	initialTablets := 0
	if _, err := validateReplication("west", true, 1, true, map[string]string{"class": "NetworkTopologyStrategy", "west": "1"}, &initialTablets); err == nil || !strings.Contains(err.Error(), "vnodes") {
		t.Fatalf("tablet keyspace was admitted for LWT: %v", err)
	}
}

func TestScyllaClusterRequiresVerifiedTLSAndLoopbackDevelopment(t *testing.T) {
	cfg := Config{Hosts: []string{"scylla.example.org"}, Port: 9142, DataCenter: "west", Keyspace: "mantis"}
	if _, err := cfg.clusterConfig(); err == nil || !strings.Contains(err.Error(), "TLS_SERVER_NAME") {
		t.Fatalf("remote connection accepted without TLS identity: %v", err)
	}
	cfg.TLSServerName = "scylla.example.org"
	cluster, err := cfg.clusterConfig()
	if err != nil || cluster.SslOpts == nil || !cluster.SslOpts.EnableHostVerification || cluster.SslOpts.Config.InsecureSkipVerify {
		t.Fatalf("expected verified TLS, got error %v", err)
	}
	cfg.Development = true
	cfg.TLSServerName = ""
	if _, err := cfg.clusterConfig(); err == nil {
		t.Fatal("development accepted a non-loopback hostname")
	}
	cfg.Hosts = []string{"127.0.0.1"}
	cluster, err = cfg.clusterConfig()
	if err != nil || cluster.Dialer == nil || cluster.SslOpts != nil {
		t.Fatalf("expected the loopback transport, got error %v", err)
	}
	if conn, err := cluster.Dialer.DialContext(t.Context(), "tcp", "192.0.2.1:9042"); err == nil {
		conn.Close()
		t.Fatal("development dialer accepted an advertised non-loopback address")
	} else if !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("development attempted a non-loopback connection: %v", err)
	}
}

func TestScyllaProbeHonorsCancellationDuringSessionHandshake(t *testing.T) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	if err := listener.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := Probe(ctx, Config{Hosts: []string{"127.0.0.1"}, Port: listener.Addr().(*net.TCPAddr).Port, DataCenter: "west", Keyspace: "mantis", Development: true})
		result <- err
	}()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("the probe waited for the driver handshake after cancellation")
	}
}
