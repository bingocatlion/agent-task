// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"time"

	"github.com/gocql/gocql"
)

// Report describes observed metadata, not the liveness of the reported members.
type Report struct {
	Engine                      string `json:"engine"`
	EngineVersion               string `json:"engine_version"`
	WriteDataCenter             string `json:"write_data_center"`
	ReportedMembers             int    `json:"reported_members"`
	ReportedRacks               int    `json:"reported_racks"`
	Development                 bool   `json:"development"`
	TLSVerified                 bool   `json:"tls_verified"`
	SchemaAgreement             bool   `json:"schema_agreement"`
	KeyspaceReplicationVerified bool   `json:"keyspace_replication_verified"`
	ReplicationFactor           int    `json:"replication_factor,omitempty"`
}

// Probe reads ScyllaDB topology and keyspace settings without changing schema or data.
func Probe(ctx context.Context, cfg Config) (Report, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cluster, err := cfg.clusterConfig()
	if err != nil {
		return Report{}, err
	}
	session, err := connect(ctx, cluster)
	if err != nil {
		return Report{}, err
	}
	defer session.Close()
	return inspectTopology(ctx, session, cfg)
}

// CreateSession lacks a caller context. Transfer ownership only while the caller awaits it.
func connect(ctx context.Context, cluster *gocql.ClusterConfig) (*gocql.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results := make(chan *gocql.Session)
	go func() {
		session, err := cluster.CreateSession()
		if err != nil {
			session = nil
		}
		select {
		case results <- session:
		case <-ctx.Done():
			if session != nil {
				session.Close()
			}
		}
	}()
	select {
	case session := <-results:
		if session == nil {
			return nil, errors.New("ScyllaDB connection failed; verify TLS, credentials, and the configured write data center")
		}
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func inspectTopology(ctx context.Context, session *gocql.Session, cfg Config) (Report, error) {
	var release, localDC, localRack string
	var localID gocql.UUID
	const readLocal = `SELECT host_id, data_center, rack FROM system.local WHERE key = 'local'`
	if err := session.QueryWithContext(ctx, readLocal).Consistency(gocql.One).Scan(&localID, &localDC, &localRack); err != nil || localID.IsEmpty() {
		return Report{}, probeError(ctx, "could not read ScyllaDB local member metadata")
	}
	// system.local.release_version may describe Cassandra protocol compatibility.
	const readVersion = `SELECT version FROM system.versions WHERE key = 'local'`
	if err := session.QueryWithContext(ctx, readVersion).SetHostID(localID.String()).Consistency(gocql.One).Scan(&release); err != nil || release == "" {
		return Report{}, probeError(ctx, "could not read the native ScyllaDB engine version")
	}
	members := []member{{ID: localID.String(), DataCenter: localDC, Rack: localRack}}
	const readPeers = `SELECT host_id, data_center, rack FROM system.peers`
	peers := session.QueryWithContext(ctx, readPeers).SetHostID(localID.String()).Consistency(gocql.One).Iter()
	for {
		var id gocql.UUID
		var peer member
		if !peers.Scan(&id, &peer.DataCenter, &peer.Rack) {
			break
		}
		if !id.IsEmpty() {
			peer.ID = id.String()
		}
		members = append(members, peer)
	}
	if err := peers.Close(); err != nil {
		return Report{}, probeError(ctx, "could not read ScyllaDB peer metadata")
	}
	racks, err := validateTopology(cfg.DataCenter, cfg.Development, members)
	if err != nil {
		return Report{}, err
	}
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		return Report{}, probeError(ctx, "ScyllaDB schema agreement could not be confirmed")
	}
	report := Report{Engine: "scylladb", EngineVersion: release, WriteDataCenter: cfg.DataCenter, ReportedMembers: len(members),
		ReportedRacks: racks, Development: cfg.Development, TLSVerified: !cfg.Development, SchemaAgreement: true}
	const readKeyspace = `SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?`
	var durable bool
	var replication map[string]string
	err = session.QueryWithContext(ctx, readKeyspace, cfg.Keyspace).SetHostID(localID.String()).Consistency(gocql.One).Scan(&durable, &replication)
	if errors.Is(err, gocql.ErrNotFound) {
		return report, nil
	}
	if err != nil {
		return Report{}, probeError(ctx, "could not read the ScyllaDB keyspace metadata")
	}
	const readTablets = `SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = ?`
	var initialTablets *int
	err = session.QueryWithContext(ctx, readTablets, cfg.Keyspace).SetHostID(localID.String()).Consistency(gocql.One).Scan(&initialTablets)
	if err != nil && !errors.Is(err, gocql.ErrNotFound) {
		return Report{}, probeError(ctx, "could not read the ScyllaDB keyspace tablet settings")
	}
	factor, err := validateReplication(cfg.DataCenter, cfg.Development, len(members), durable, replication, initialTablets)
	if err != nil {
		return Report{}, err
	}
	report.KeyspaceReplicationVerified, report.ReplicationFactor = true, factor
	return report, nil
}

func probeError(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New(message)
}
