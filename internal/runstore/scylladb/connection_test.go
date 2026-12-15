// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/tls"
	"strings"
	"testing"

	"github.com/gocql/gocql"
)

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
