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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"mantis.local/mantis/hub/storage"
)

type Config struct {
	Hosts                 []string
	Port                  int
	DataCenter, Keyspace  string
	Username, Password    string
	CAFile, TLSServerName string
	Development           bool
	InstanceID            string
}

var (
	keyspaceName   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)
	dataCenterName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	dnsLabel       = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
)

func (cfg Config) clusterConfig() (*gocql.ClusterConfig, error) {
	if len(cfg.Hosts) == 0 || len(cfg.Hosts) > 5 {
		return nil, errors.New("MANTIS_SCYLLADB_HOSTS must contain one to five comma-separated contact hosts")
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return nil, errors.New("MANTIS_SCYLLADB_PORT must be between 1 and 65535")
	}
	if !dataCenterName.MatchString(cfg.DataCenter) {
		return nil, errors.New("MANTIS_SCYLLADB_DATACENTER must name the fixed write data center")
	}
	if !keyspaceName.MatchString(cfg.Keyspace) || strings.HasPrefix(cfg.Keyspace, "system") {
		return nil, errors.New("MANTIS_SCYLLADB_KEYSPACE must be a lowercase application keyspace")
	}
	if cfg.InstanceID != "" && !storage.ValidRuntimeIdentifier(cfg.InstanceID) {
		return nil, errors.New("MANTIS_INSTANCE_ID must be a valid ScyllaDB migration instance identifier")
	}
	if (cfg.Username == "") != (cfg.Password == "") {
		return nil, errors.New("MANTIS_SCYLLADB_USERNAME and MANTIS_SCYLLADB_PASSWORD must be set together")
	}
	hosts := make([]string, len(cfg.Hosts))
	for i, raw := range cfg.Hosts {
		host := strings.TrimSpace(raw)
		if !validHost(host) {
			return nil, errors.New("MANTIS_SCYLLADB_HOSTS must contain host names or IP addresses without ports")
		}
		if cfg.Development && !loopbackHost(host) {
			return nil, errors.New("ScyllaDB development mode only accepts loopback contact hosts")
		}
		hosts[i] = host
	}
	cluster := gocql.NewCluster(hosts...)
	cluster.Port = cfg.Port
	cluster.ProtoVersion = 4
	cluster.ConnectTimeout = 2 * time.Second
	cluster.Timeout = 3 * time.Second
	cluster.WriteTimeout = 2 * time.Second
	cluster.MaxWaitSchemaAgreement = 3 * time.Second
	cluster.InitialReconnectionPolicy = &gocql.ConstantReconnectionPolicy{MaxRetries: 1}
	cluster.Logger = log.New(io.Discard, "", 0)
	cluster.DisableShardAwarePort = true
	cluster.Consistency = gocql.LocalQuorum
	cluster.SerialConsistency = gocql.LocalSerial
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(cfg.DataCenter))
	cluster.HostFilter = gocql.HostFilterFunc(func(host *gocql.HostInfo) bool {
		return host.DataCenter() == cfg.DataCenter && (!cfg.Development || host.ConnectAddress().IsLoopback())
	})
	if cfg.Development {
		if cfg.CAFile != "" || cfg.TLSServerName != "" || cfg.Username != "" {
			return nil, errors.New("the ScyllaDB loopback fixture does not accept TLS or credentials")
		}
		cluster.Dialer = loopbackDialer{net.Dialer{Timeout: cluster.ConnectTimeout}}
		return cluster, nil
	}
	if !validHost(cfg.TLSServerName) {
		return nil, errors.New("MANTIS_SCYLLADB_TLS_SERVER_NAME must match the server certificate")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.TLSServerName}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, errors.New("could not read MANTIS_SCYLLADB_CA_FILE")
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("MANTIS_SCYLLADB_CA_FILE does not contain a PEM certificate")
		}
	}
	cluster.SslOpts = &gocql.SslOptions{Config: tlsConfig, EnableHostVerification: true}
	if cfg.Username != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{Username: cfg.Username, Password: cfg.Password}
	}
	return cluster, nil
}

// tenantQueueGroup identifies a configured CQL backend for in-process queues.
func (cfg Config) tenantQueueGroup() string {
	hosts := make([]string, 0, len(cfg.Hosts))
	for _, raw := range cfg.Hosts {
		host := strings.ToLower(strings.TrimSpace(raw))
		if addr, err := netip.ParseAddr(host); err == nil {
			host = addr.String()
		}
		hosts = append(hosts, host)
	}
	slices.Sort(hosts)
	endpoint := net.JoinHostPort(strings.Join(slices.Compact(hosts), ","), strconv.Itoa(cfg.Port))
	return endpoint + "/" + cfg.DataCenter + "/" + cfg.Keyspace
}

func validHost(host string) bool {
	if address, err := netip.ParseAddr(host); err == nil {
		return address.Zone() == "" && !address.IsUnspecified()
	}
	if len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if !dnsLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func loopbackHost(host string) bool {
	address, err := netip.ParseAddr(host)
	return err == nil && address.Unmap().IsLoopback()
}

type loopbackDialer struct{ net.Dialer }

func (d loopbackDialer) DialContext(ctx context.Context, network, target string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(target)
	if err != nil || !loopbackHost(host) {
		return nil, errors.New("ScyllaDB development mode rejected a non-loopback connection")
	}
	return d.Dialer.DialContext(ctx, network, target)
}
