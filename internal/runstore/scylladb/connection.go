// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

type ConnectionConfig struct {
	Hosts       []string
	Port        int
	DataCenter  string
	Keyspace    string
	Username    string
	Password    string
	ServerName  string
	CAFile      string
	Development bool
}

var (
	executionDCName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	executionDNSLabel = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
)

// OpenConnection selects a pre-provisioned keyspace in one write data center.
// Connections outside a loopback development fixture always verify TLS.
func OpenConnection(ctx context.Context, config ConnectionConfig) (*gocql.Session, error) {
	cluster, err := config.cluster()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	session, err := cluster.CreateSession()
	if err != nil {
		return nil, errors.New("could not connect to the ScyllaDB execution keyspace using the configured endpoint and credentials")
	}
	var currentDC string
	if err := session.Query("SELECT data_center FROM system.local WHERE key = 'local'").WithContext(ctx).Consistency(gocql.One).Scan(&currentDC); err != nil {
		session.Close()
		return nil, errors.New("could not read the ScyllaDB execution data center")
	}
	if currentDC != config.DataCenter {
		session.Close()
		return nil, errors.New("the connected ScyllaDB node is outside the configured execution data center")
	}
	return session, nil
}

func (config ConnectionConfig) cluster() (*gocql.ClusterConfig, error) {
	if len(config.Hosts) == 0 || config.Port < 1 || config.Port > 65535 {
		return nil, errors.New("set MANTIS_EXECUTION_SCYLLADB_HOSTS and a valid MANTIS_EXECUTION_SCYLLADB_PORT")
	}
	if !executionDCName.MatchString(config.DataCenter) {
		return nil, errors.New("set MANTIS_EXECUTION_SCYLLADB_DATACENTER to the execution write data center")
	}
	if err := validateKeyspace(config.Keyspace); err != nil {
		return nil, err
	}
	if (config.Username == "") != (config.Password == "") {
		return nil, errors.New("set both the ScyllaDB execution role username and password")
	}
	for _, host := range config.Hosts {
		if !validExecutionHostname(host) || config.Development && !executionLoopbackHost(host) {
			return nil, errors.New("ScyllaDB hosts must be names or addresses without ports, with IP loopback required in development mode")
		}
	}
	cluster := gocql.NewCluster(config.Hosts...)
	cluster.Keyspace = config.Keyspace
	cluster.Port = config.Port
	cluster.ProtoVersion = 4
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Timeout, cluster.ReadTimeout, cluster.WriteTimeout = 3*time.Second, 3*time.Second, 3*time.Second
	cluster.MaxWaitSchemaAgreement = 5 * time.Second
	cluster.InitialReconnectionPolicy = &gocql.ConstantReconnectionPolicy{MaxRetries: 1}
	cluster.Logger = log.New(io.Discard, "", 0)
	cluster.DisableShardAwarePort = true
	cluster.Consistency = gocql.LocalQuorum
	cluster.SerialConsistency = gocql.LocalSerial
	cluster.PoolConfig.HostSelectionPolicy = dispatchSerialReplicaPolicy{
		HostSelectionPolicy: gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(config.DataCenter)),
	}
	cluster.HostFilter = gocql.HostFilterFunc(func(host *gocql.HostInfo) bool {
		return host.DataCenter() == config.DataCenter && (!config.Development || host.ConnectAddress().IsLoopback())
	})
	if config.Development {
		if config.CAFile != "" || config.ServerName != "" || config.Username != "" {
			return nil, errors.New("ScyllaDB development mode uses an isolated loopback fixture without TLS or credentials")
		}
		cluster.Dialer = executionLoopbackDialer{net.Dialer{Timeout: cluster.ConnectTimeout}}
		return cluster, nil
	}
	if !validExecutionHostname(config.ServerName) {
		return nil, errors.New("set MANTIS_EXECUTION_SCYLLADB_TLS_SERVER_NAME to the server certificate name")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: config.ServerName}
	if config.CAFile != "" {
		pem, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, errors.New("cannot read MANTIS_EXECUTION_SCYLLADB_CA_FILE")
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("MANTIS_EXECUTION_SCYLLADB_CA_FILE must contain a PEM certificate")
		}
	}
	cluster.SslOpts = &gocql.SslOptions{Config: tlsConfig, EnableHostVerification: true}
	if config.Username != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{Username: config.Username, Password: config.Password}
	}
	return cluster, nil
}

func validExecutionHostname(host string) bool {
	if address, err := netip.ParseAddr(host); err == nil {
		return address.Zone() == "" && !address.IsUnspecified()
	}
	if len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if !executionDNSLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func executionLoopbackHost(host string) bool {
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Unmap().IsLoopback()
}

type executionLoopbackDialer struct{ net.Dialer }

func (d executionLoopbackDialer) DialContext(ctx context.Context, network, target string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(target)
	if err != nil || !executionLoopbackHost(host) {
		return nil, errors.New("ScyllaDB development mode rejected a non-loopback connection")
	}
	return d.Dialer.DialContext(ctx, network, target)
}
