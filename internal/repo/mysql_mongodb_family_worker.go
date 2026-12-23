// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

type mysqlNativeFamilyWorkerLifecycle struct {
	*RunsRepo
	*MySQLNativeFamilyChildLifecycle
}

var _ runstore.Lifecycle = (*mysqlNativeFamilyWorkerLifecycle)(nil)
var _ runstore.ChildLifecycle = (*mysqlNativeFamilyWorkerLifecycle)(nil)

// NewMySQLNativeFamilyWorkerLifecycle combines the verified child adapter with
// the relational lifecycle for isolated Worker verification. It does not
// authorize opening the candidate through the execution startup path.
func NewMySQLNativeFamilyWorkerLifecycle(store *Store, proof MySQLMongoNativeFamilyReadback) (*mysqlNativeFamilyWorkerLifecycle, error) {
	children, err := NewMySQLNativeFamilyChildLifecycle(store, proof)
	if err != nil {
		return nil, err
	}
	return &mysqlNativeFamilyWorkerLifecycle{RunsRepo: store.RunsRepo, MySQLNativeFamilyChildLifecycle: children}, nil
}

func (l *mysqlNativeFamilyWorkerLifecycle) RequiresDispatchKey() bool { return true }

// RunnerBackend binds the Worker and Runner HTTP transport to the same
// candidate queue without changing the ordinary SQL registry.
func (l *mysqlNativeFamilyWorkerLifecycle) RunnerBackend() *RunnersRepo {
	runners := *l.RunsRepo.runners
	runners.mysqlNativeFamily = l.MySQLNativeFamilyChildLifecycle
	return &runners
}

func (l *mysqlNativeFamilyWorkerLifecycle) RunsForRecovery() ([]domain.Run, error) {
	runs, err := l.RunsRepo.RunsForRecovery()
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(runs, func(run domain.Run) bool {
		return run.ExecutionContext.ProjectID != l.proof.ProjectID
	}), nil
}

func (l *mysqlNativeFamilyWorkerLifecycle) PutRun(run domain.Run) error {
	if strings.HasPrefix(run.ID, runstore.NativeRunnerChildRunPrefix) {
		return l.MySQLNativeFamilyChildLifecycle.PutRun(run)
	}
	return l.RunsRepo.PutRun(run)
}

func (l *mysqlNativeFamilyWorkerLifecycle) PutRunAtRevision(run domain.Run, revision int) error {
	if strings.HasPrefix(run.ID, runstore.NativeRunnerChildRunPrefix) {
		return l.MySQLNativeFamilyChildLifecycle.PutRunAtRevision(run, revision)
	}
	return l.RunsRepo.PutRunAtRevision(run, revision)
}

func (l *mysqlNativeFamilyWorkerLifecycle) TryAcquireRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	if strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		return l.MySQLNativeFamilyChildLifecycle.TryAcquireRunLease(runID, instanceID, generation, ttl)
	}
	return l.RunsRepo.TryAcquireRunLease(runID, instanceID, generation, ttl)
}

func (l *mysqlNativeFamilyWorkerLifecycle) RenewRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	if strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		return l.MySQLNativeFamilyChildLifecycle.RenewRunLease(runID, instanceID, generation, ttl)
	}
	return l.RunsRepo.RenewRunLease(runID, instanceID, generation, ttl)
}

func (l *mysqlNativeFamilyWorkerLifecycle) ReleaseRunLease(runID, instanceID string, generation int) error {
	if strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		return l.MySQLNativeFamilyChildLifecycle.ReleaseRunLease(runID, instanceID, generation)
	}
	return l.RunsRepo.ReleaseRunLease(runID, instanceID, generation)
}
