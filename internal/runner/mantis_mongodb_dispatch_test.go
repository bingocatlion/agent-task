// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
)

func TestMantisMongoDBDispatch(t *testing.T) {
	if os.Getenv("MANTIS_MONGODB_VERIFY_REAL_RUNNER") != "1" {
		t.Skip("use the MongoDB TLS fixture to run the native Runner scenarios")
	}
	databaseURI, err := url.Parse(os.Getenv("MANTIS_MONGODB_URI"))
	if err != nil || databaseURI.Scheme != "mongodb" || databaseURI.User != nil ||
		databaseURI.Query().Get("replicaSet") != "mantis-native" || databaseURI.Query().Get("tls") != "true" ||
		databaseURI.Query().Get("tlsCAFile") == "" || os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_runner_fixture" ||
		os.Getenv("MANTIS_HUB_BIN") == "" {
		t.Fatal("Runner integration requires the isolated MongoDB TLS fixture")
	}
	endpoints := strings.Split(databaseURI.Host, ",")
	if len(endpoints) != 3 {
		t.Fatal("Runner integration requires a three-member replica set")
	}
	for _, endpoint := range endpoints {
		host, _, err := net.SplitHostPort(endpoint)
		if err != nil || host != "127.0.0.1" {
			t.Fatal("Runner integration requires loopback MongoDB endpoints")
		}
	}
	for _, scenario := range []string{"success", "lost-receipt", "failure", "cancel", "revoked-agent", "seal-before-create", "automatic"} {
		t.Run(scenario, func(t *testing.T) {
			testMantisHubDispatchBackend(t, scenario, "mongodb", "")
		})
	}
}
