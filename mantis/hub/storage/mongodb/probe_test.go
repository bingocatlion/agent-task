// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"
)

func TestWritableReplicaSetTopology(t *testing.T) {
	sessions := 30
	valid := helloReply{SetName: "hub-test", WritablePrimary: true, Hosts: []string{"localhost:27017"},
		SessionMinutes: &sessions, MaxWireVersion: 25}
	report, err := classifyTopology(valid, "hub-test")
	if err != nil || report.ReplicaSet != "hub-test" || report.ReportedDataMembers != 1 || report.MaxWireVersion != 25 {
		t.Fatalf("single-member development replica set was not accepted: %+v, %v", report, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*helloReply)
		want string
	}{
		{"standalone", func(reply *helloReply) { reply.SetName = "" }, "replica set"},
		{"wrong set", func(reply *helloReply) { reply.SetName = "another" }, "configured replica set"},
		{"router", func(reply *helloReply) { reply.Message = "isdbgrid" }, "sharded"},
		{"secondary", func(reply *helloReply) { reply.WritablePrimary = false }, "writable primary"},
		{"sessions disabled", func(reply *helloReply) { reply.SessionMinutes = nil }, "sessions"},
		{"unusable primary", func(reply *helloReply) { reply.Hosts = nil }, "data-bearing"},
		{"old wire version", func(reply *helloReply) { reply.MaxWireVersion = 6 }, "wire version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := valid
			tc.edit(&reply)
			if _, err := classifyTopology(reply, "hub-test"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q rejection, got %v", tc.want, err)
			}
		})
	}
}

func TestTopologyDecodesMongoDBHelloFields(t *testing.T) {
	data, err := bson.Marshal(bson.D{
		{Key: "setName", Value: "team"}, {Key: "isWritablePrimary", Value: true},
		{Key: "hosts", Value: bson.A{"a:27017", "b:27017"}}, {Key: "passives", Value: bson.A{"c:27017"}},
		{Key: "arbiters", Value: bson.A{"voter:27017"}}, {Key: "logicalSessionTimeoutMinutes", Value: int32(30)},
		{Key: "maxWireVersion", Value: int32(25)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var hello helloReply
	if err := bson.Unmarshal(data, &hello); err != nil {
		t.Fatal(err)
	}
	got, err := classifyTopology(hello, "")
	if err != nil || got.ReportedDataMembers != 3 || got.ReportedArbiters != 1 {
		t.Fatalf("unexpected BSON topology: %+v, %v", got, err)
	}
}

func TestProbeConnectionOptions(t *testing.T) {
	for _, tc := range []struct{ name, uri, want string }{
		{"local replica set", "mongodb://localhost:27018/?replicaSet=dev", ""},
		{"IPv6 fixture", "mongodb://[::1]:27018/", ""},
		{"verified TLS and discovered members", "mongodb://a.example.invalid:27017/?tls=true", ""},
		{"plaintext remote", "mongodb://fixture:private-fixture-password@remote.example.invalid/", "verified TLS"},
		{"insecure TLS", "mongodb://remote.example.invalid/?tls=true&tlsInsecure=true", "must verify"},
		{"direct connection", "mongodb://localhost/?directConnection=true", "replica set discovery"},
		{"load balancer", "mongodb://localhost/?loadBalanced=true", "replica set discovery"},
		{"missing URI", "", "MANTIS_MONGODB_URI"},
		{"malformed", "not-mongodb://fixture:private-fixture-password@remote.example.invalid", "invalid MongoDB URI"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options, err := mongoClientOptions(tc.uri)
			if tc.want == "" {
				if err != nil || options == nil {
					t.Fatalf("valid options were rejected: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private-fixture-password") {
				t.Fatal("missing rejection or connection diagnostics exposed the URI secret")
			}
		})
	}
}

func TestPlaintextDiscoveryCannotDialAnotherHost(t *testing.T) {
	config, err := mongoClientOptions("mongodb://localhost/")
	if err != nil || config.Dialer == nil {
		t.Fatal("local fixture requires a loopback-only dialer")
	}
	if _, err := config.Dialer.DialContext(t.Context(), "tcp", "192.0.2.1:27017"); err == nil || !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("an advertised remote endpoint should be rejected before dialing: %v", err)
	}
}

func TestMongoSelectionTimeoutHonorsShorterConfiguredBudget(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  time.Duration
	}{
		{"?serverSelectionTimeoutMS=3000", 3 * time.Second},
		{"", probeTimeout},
		{"?serverSelectionTimeoutMS=0", probeTimeout},
		{"?serverSelectionTimeoutMS=60000", probeTimeout},
	} {
		config, err := mongoClientOptions("mongodb://localhost/" + tc.query)
		if err != nil {
			t.Fatal(err)
		}
		if config.ServerSelectionTimeout == nil || *config.ServerSelectionTimeout != tc.want {
			t.Errorf("%q: selection budget = %v, want %v", tc.query, config.ServerSelectionTimeout, tc.want)
		}
	}
}

func TestProbeRespectsCancellationAndRejectsSystemDatabases(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Probe(ctx, "mongodb://localhost/", "mantis"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancelled probe to return immediately, got %v", err)
	}
	for _, name := range []string{"admin", "config", "LOCAL", "test/parent", "invalid database", ""} {
		if validDatabaseName(name) {
			t.Fatalf("accepted invalid application database %q", name)
		}
	}
}

func TestProbeTimesOutWhenTheLocalPeerDoesNotCompleteTheHandshake(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	uri := "mongodb://fixture:private-fixture-password@" + listener.Addr().String() + "/"
	if _, err := Probe(ctx, uri, "mantis"); !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "private-fixture-password") {
		t.Fatal("a stalled connection did not honor the deadline or exposed connection credentials")
	}
}

func TestSnapshotProbeUsesReadOnlySnapshotTransaction(t *testing.T) {
	ctx := t.Context()
	dispatched := make([]event.CommandStartedEvent, 0, 2)
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		dispatched = append(dispatched, *cmd)
	}}
	config := options.Client().SetMonitor(monitor)
	deployment := drivertest.NewMockDeployment(
		bson.D{{Key: "ok", Value: 1}, {Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)}, {Key: "ns", Value: "mantis.schema_migrations"}, {Key: "firstBatch", Value: bson.A{}},
		}}},
		bson.D{{Key: "ok", Value: 1}},
		bson.D{{Key: "ok", Value: 1}}, // endSessions on disconnect
	)
	if err := xoptions.SetInternalClientOptions(config, "deployment", deployment); err != nil {
		t.Fatal(err)
	}
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	if err := probeSnapshot(ctx, client, "mantis"); err != nil {
		t.Fatal(err)
	}
	if len(dispatched) != 2 || dispatched[0].CommandName != "find" || dispatched[1].CommandName != "commitTransaction" {
		t.Fatal("expected only a find followed by commitTransaction")
	}
	read := dispatched[0]
	level, _ := read.Command.Lookup("readConcern", "level").StringValueOK()
	started, _ := read.Command.Lookup("startTransaction").BooleanOK()
	if read.DatabaseName != "mantis" || level != "snapshot" || !started {
		t.Fatal("the probe must read the application database inside a snapshot transaction")
	}
	writeConcern, _ := dispatched[1].Command.Lookup("writeConcern", "w").StringValueOK()
	if writeConcern != "majority" {
		t.Fatal("the probe transaction must use majority commit options")
	}
}
