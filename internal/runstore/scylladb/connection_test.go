// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gocql/gocql"
)

func TestExecutionConnectionRefusesInvalidConfigurationAndCancelledStartup(t *testing.T) {
	config := ConnectionConfig{
		Hosts: []string{"scylla.internal"}, Port: 9042, DataCenter: "dc1", Keyspace: "execution_fixture", ServerName: "scylla.internal",
	}
	badCA := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(badCA, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		change func(*ConnectionConfig)
		want   string
	}{
		{"missing hosts", func(c *ConnectionConfig) { c.Hosts = nil }, "HOSTS"},
		{"invalid data center", func(c *ConnectionConfig) { c.DataCenter = "dc one" }, "DATACENTER"},
		{"invalid keyspace", func(c *ConnectionConfig) { c.Keyspace = "mixed;value" }, "keyspace"},
		{"oversized hostname", func(c *ConnectionConfig) { c.Hosts = []string{strings.Repeat("a", 254)} }, "hosts"},
		{"missing CA", func(c *ConnectionConfig) { c.CAFile = badCA + ".missing" }, "cannot read"},
		{"invalid CA", func(c *ConnectionConfig) { c.CAFile = badCA }, "PEM certificate"},
		{"TLS in plaintext fixture", func(c *ConnectionConfig) { c.Hosts, c.Development = []string{"127.0.0.1"}, true }, "without TLS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			altered := config
			tc.change(&altered)
			if session, err := OpenConnection(t.Context(), altered); session != nil || err == nil ||
				!strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
				t.Fatalf("invalid configuration got session=%t, error=%v", session != nil, err)
			}
		})
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if session, err := OpenConnection(ctx, config); session != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled startup got session=%t, error=%v", session != nil, err)
	}
}

func TestExecutionConnectionPinsDataCenterConsistencyAndVerifiesTLS(t *testing.T) {
	config := ConnectionConfig{Hosts: []string{"scylla.internal"}, Port: 9042, DataCenter: "dc1", Keyspace: "execution_fixture",
		ServerName: "scylla.internal", Username: "read_role", Password: "fixture credential"}
	cluster, err := config.cluster()
	if err != nil {
		t.Fatal(err)
	}
	if cluster.Keyspace != config.Keyspace || cluster.Consistency != gocql.LocalQuorum || cluster.SerialConsistency != gocql.LocalSerial {
		t.Fatal("execution session did not select the correct keyspace and local consistency")
	}
	if cluster.SslOpts == nil || !cluster.SslOpts.EnableHostVerification || cluster.SslOpts.ServerName != config.ServerName ||
		cluster.SslOpts.InsecureSkipVerify || cluster.SslOpts.MinVersion < tls.VersionTLS12 {
		t.Fatal("execution session did not verify the ScyllaDB certificate and hostname")
	}
	config.ServerName = ""
	if _, err := config.cluster(); err == nil {
		t.Fatal("the remote connection accepted an absent TLS server name")
	}
	config.ServerName, config.Username = "scylla.internal", ""
	if _, err := config.cluster(); err == nil || strings.Contains(err.Error(), config.Password) {
		t.Fatal("partial credentials were accepted or exposed")
	}
}

func TestExecutionDevelopmentConnectionRestrictsDiscoveredAddresses(t *testing.T) {
	config := ConnectionConfig{Hosts: []string{"127.0.0.1"}, Port: 9042, DataCenter: "dc1", Keyspace: "execution_fixture", Development: true}
	cluster, err := config.cluster()
	if err != nil || cluster.SslOpts != nil || cluster.Dialer == nil {
		t.Fatalf("loopback fixture configuration: %v", err)
	}
	if _, err := cluster.Dialer.DialContext(context.Background(), "tcp", "192.0.2.9:9042"); err == nil || !strings.Contains(err.Error(), "non-loopback") {
		t.Fatal("the development dialer did not reject a non-loopback discovered address")
	}
	config.Hosts = []string{"scylla.internal"}
	if _, err := config.cluster(); err == nil {
		t.Fatal("the plaintext development fixture accepted a remote contact host")
	}
}
