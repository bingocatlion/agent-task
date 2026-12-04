// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"os"
	"regexp"
	"testing"
)

func TestMantisScyllaDispatchSuccess(t *testing.T)      { runScyllaRunnerFixture(t, "success") }
func TestMantisScyllaDispatchLostReceipt(t *testing.T)  { runScyllaRunnerFixture(t, "lost-receipt") }
func TestMantisScyllaDispatchFailure(t *testing.T)      { runScyllaRunnerFixture(t, "failure") }
func TestMantisScyllaDispatchCancellation(t *testing.T) { runScyllaRunnerFixture(t, "cancel") }
func TestMantisScyllaDispatchRevocation(t *testing.T)   { runScyllaRunnerFixture(t, "revoked-agent") }
func TestMantisScyllaDispatchSealBeforeStart(t *testing.T) {
	runScyllaRunnerFixture(t, "seal-before-create")
}
func TestMantisScyllaDispatchAutomaticRecoversAcrossWorkers(t *testing.T) {
	runScyllaRunnerFixture(t, "automatic")
}

func runScyllaRunnerFixture(t *testing.T, scenario string) {
	t.Helper()
	if os.Getenv("MANTIS_SCYLLADB_VERIFY_REAL_RUNNER") != "1" {
		t.Skip("use the isolated ScyllaDB runtime fixture to run the native Runner scenarios")
	}
	if os.Getenv("MANTIS_HUB_BIN") == "" || os.Getenv("MANTIS_SCYLLADB_HOSTS") != "127.0.0.1" ||
		os.Getenv("MANTIS_SCYLLADB_DEV_MODE") != "1" || !regexp.MustCompile(`^mantis_test_service_[0-9]+$`).MatchString(os.Getenv("MANTIS_SCYLLADB_KEYSPACE")) {
		t.Fatal("Runner integration requires the disposable loopback ScyllaDB fixture")
	}
	testMantisHubDispatchBackend(t, scenario, "scylladb", "")
}
