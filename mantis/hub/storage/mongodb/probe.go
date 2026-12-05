// SPDX-License-Identifier: GPL-3.0-only
// Package mongodb implements the Hub's MongoDB storage adapter.
package mongodb

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// The hello command was introduced in MongoDB 4.2, wire protocol version 8.
const helloMinWireVersion = 8

const probeTimeout = 10 * time.Second
const ledgerCollection = "schema_migrations"

// Topology describes the topology reported by the current primary.
type Topology struct {
	ReplicaSet          string `json:"replica_set"`
	ReportedDataMembers int    `json:"reported_data_members"`
	ReportedArbiters    int    `json:"reported_arbiters"`
	MaxWireVersion      int    `json:"max_wire_version"`
}

// ProbeReport includes observed topology and a read-only snapshot check.
type ProbeReport struct {
	Engine string `json:"engine"`
	Topology
	TLSVerified  bool `json:"tls_verified"`
	SnapshotRead bool `json:"snapshot_read"`
}

type helloReply struct {
	SetName         string   `bson:"setName"`
	WritablePrimary bool     `bson:"isWritablePrimary"`
	Message         string   `bson:"msg"`
	Hosts           []string `bson:"hosts"`
	Passives        []string `bson:"passives"`
	Arbiters        []string `bson:"arbiters"`
	SessionMinutes  *int     `bson:"logicalSessionTimeoutMinutes"`
	MaxWireVersion  int      `bson:"maxWireVersion"`
}

// classifyTopology accepts only a writable, session-capable replica set.
func classifyTopology(reply helloReply, expectedSet string) (Topology, error) {
	switch {
	case reply.Message == "isdbgrid":
		return Topology{}, errors.New("sharded MongoDB topologies are outside the Hub replica set contract")
	case reply.SetName == "":
		return Topology{}, errors.New("MongoDB must be an initialized replica set")
	case expectedSet != "" && reply.SetName != expectedSet:
		return Topology{}, errors.New("MongoDB did not report the configured replica set")
	case !reply.WritablePrimary:
		return Topology{}, errors.New("MongoDB did not report a writable primary")
	case reply.MaxWireVersion < helloMinWireVersion:
		return Topology{}, errors.New("MongoDB wire version does not support the hello command")
	case reply.SessionMinutes == nil || *reply.SessionMinutes <= 0:
		return Topology{}, errors.New("MongoDB logical sessions are required for transactions")
	case len(reply.Hosts) == 0:
		return Topology{}, errors.New("MongoDB primary did not report data-bearing members")
	}
	return Topology{ReplicaSet: reply.SetName, ReportedDataMembers: len(reply.Hosts) + len(reply.Passives),
		ReportedArbiters: len(reply.Arbiters), MaxWireVersion: reply.MaxWireVersion}, nil
}

// Probe checks the connected primary and runs a read-only snapshot transaction.
// It does not create collections or write probe data.
func Probe(ctx context.Context, uri, database string) (ProbeReport, error) {
	client, report, err := connectMongo(ctx, uri, database)
	if err != nil {
		return ProbeReport{}, err
	}
	disconnectMongo(ctx, client)
	return report, nil
}

// connectMongo checks topology and snapshot access before returning an owned client.
func connectMongo(ctx context.Context, uri, database string) (*mongo.Client, ProbeReport, error) {
	if !validDatabaseName(database) {
		return nil, ProbeReport{}, errors.New("set MANTIS_MONGODB_DATABASE to a valid application database name")
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, ProbeReport{}, err
	}
	config, err := mongoClientOptions(uri)
	if err != nil {
		return nil, ProbeReport{}, err
	}
	client, err := mongo.Connect(config)
	if err != nil {
		return nil, ProbeReport{}, errors.New("could not initialize the MongoDB client")
	}
	keep := false
	defer func() {
		if !keep {
			disconnectMongo(ctx, client)
		}
	}()
	var hello helloReply
	err = client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}},
		options.RunCmd().SetReadPreference(readpref.Primary())).Decode(&hello)
	if err != nil {
		return nil, ProbeReport{}, probeError(ctx, "could not read the MongoDB primary topology; check reachability, replica set, credentials and TLS")
	}
	var expected string
	if config.ReplicaSet != nil {
		expected = *config.ReplicaSet
	}
	topology, err := classifyTopology(hello, expected)
	if err != nil {
		return nil, ProbeReport{}, err
	}
	if err := probeSnapshot(ctx, client, database); err != nil {
		return nil, ProbeReport{}, probeError(ctx, "MongoDB snapshot transaction failed; check the database user's read access and deployment transaction settings")
	}
	keep = true
	return client, ProbeReport{Engine: "mongodb", Topology: topology, TLSVerified: config.TLSConfig != nil, SnapshotRead: true}, nil
}

// disconnectMongo bounds cleanup even after the request has been cancelled.
func disconnectMongo(ctx context.Context, client *mongo.Client) {
	cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer done()
	_ = client.Disconnect(cleanup)
}

// probeSnapshot uses the planned migration namespace without changing its contents.
func probeSnapshot(ctx context.Context, client *mongo.Client, database string) error {
	collection := client.Database(database).Collection(ledgerCollection)
	_, err := runTransaction(ctx, client, "", func(ctx context.Context) (struct{}, error) {
		err := collection.FindOne(ctx, bson.D{{Key: "_id", Value: "__mantis_probe__"}},
			options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			err = nil
		}
		return struct{}{}, err
	})
	return err
}

// mongoClientOptions constrains driver sessions to the intended topology and transport.
func mongoClientOptions(uri string) (*options.ClientOptions, error) {
	if strings.TrimSpace(uri) == "" {
		return nil, errors.New("set MANTIS_MONGODB_URI to select a MongoDB replica set")
	}
	config := options.Client().ApplyURI(uri)
	if err := config.Validate(); err != nil {
		return nil, errors.New("invalid MongoDB URI or incompatible connection options")
	}
	if (config.Direct != nil && *config.Direct) || (config.LoadBalanced != nil && *config.LoadBalanced) {
		return nil, errors.New("MongoDB requires replica set discovery without directConnection or loadBalanced mode")
	}
	if config.TLSConfig != nil && config.TLSConfig.InsecureSkipVerify {
		return nil, errors.New("MongoDB TLS must verify the server certificate and hostname")
	}
	if config.TLSConfig == nil {
		for _, host := range config.Hosts {
			if !loopbackEndpoint(host) {
				return nil, errors.New("MongoDB requires verified TLS outside loopback fixtures")
			}
		}
		config.SetDialer(&loopbackMongoDialer{})
	}
	if budget := config.ServerSelectionTimeout; budget == nil || *budget <= 0 || *budget > probeTimeout {
		config.SetServerSelectionTimeout(probeTimeout)
	}
	return config.SetAppName("mantis-hub").SetReadPreference(readpref.Primary()), nil
}

// validDatabaseName checks the explicit application database used by transactions.
func validDatabaseName(name string) bool {
	return name != "" && len(name) < 64 && utf8.ValidString(name) && !strings.ContainsAny(name, "/\\.\"$*<>:|?\x00") &&
		!strings.ContainsFunc(name, unicode.IsSpace) && !strings.EqualFold(name, "admin") && !strings.EqualFold(name, "local") && !strings.EqualFold(name, "config")
}

// loopbackEndpoint accepts only the loopback destinations used by local fixtures.
func loopbackEndpoint(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = strings.Trim(address, "[]")
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

type loopbackMongoDialer struct{ net.Dialer }

// DialContext enforces loopback even on addresses learned during server discovery.
func (d *loopbackMongoDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if !loopbackEndpoint(address) {
		return nil, errors.New("MongoDB advertised a non-loopback address without TLS")
	}
	conn, err := d.Dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if peer, ok := conn.RemoteAddr().(*net.TCPAddr); !ok || !peer.IP.IsLoopback() {
		_ = conn.Close()
		return nil, errors.New("MongoDB connection resolved outside loopback without TLS")
	}
	return conn, nil
}

// probeError preserves request cancellation while keeping raw driver errors private.
func probeError(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New(message)
}
