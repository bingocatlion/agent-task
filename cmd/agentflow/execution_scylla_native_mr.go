// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"log"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/tracker"

	"github.com/gocql/gocql"
)

func openScyllaNativeMRObserver(ctx context.Context, session *gocql.Session, keyspace string, core scyllaRunStores,
	repositories *scylladb.RepositoriesRepo,
) (func(context.Context), error) {
	keys, err := credcrypt.FromEnv()
	if err != nil {
		return nil, err
	}
	hosts, err := scylladb.OpenGitHTTPSRepo(ctx, session, keyspace, core.accounts, keys)
	if err != nil {
		return nil, err
	}
	scopes, err := scylladb.OpenBusinessReportScopesRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	queue, err := scylladb.OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	issue, err := scylladb.NewBusinessNativeIssueEvidenceRepo(scopes, core.issues, core.runs, core.tasks, queue)
	if err != nil {
		return nil, err
	}
	ledger, err := scylladb.OpenNativeMRObservationsRepo(ctx, session, keyspace, issue, repositories, core.artifacts)
	if err != nil {
		return nil, err
	}
	var witnesses *scylladb.NativeMRTrackerRepo
	if ledger.TrackerWitnessAvailable() {
		witnesses, err = scylladb.NewNativeMRTrackerRepo(keyspace, ledger, hosts)
		if err != nil {
			return nil, err
		}
	}
	syncer := tracker.NewService()
	return func(worker context.Context) { runScyllaNativeMRObserver(worker, ledger, hosts, syncer, witnesses) }, nil
}

func runScyllaNativeMRObserver(ctx context.Context, ledger *scylladb.NativeMRObservationsRepo, hosts tracker.DirectMRHostAuthority,
	provider *tracker.Service, witnesses *scylladb.NativeMRTrackerRepo,
) {
	const pageInterval = 5 * time.Second
	ticker := time.NewTicker(pageInterval)
	defer ticker.Stop()
	var cursor scylladb.NativeMRDiscoveryCursor
	next := ledger.NextNativeMRPolls
	if witnesses != nil {
		next = witnesses.NextPolls
	}
	for ctx.Err() == nil {
		polls, err := next(ctx, &cursor, time.Now().UTC().Add(-scylladb.NativeMRObservationRefreshAge))
		if err != nil && ctx.Err() == nil {
			log.Print("ScyllaDB native MR observer: some candidates could not be verified")
		}
		for _, poll := range polls {
			if ctx.Err() != nil {
				return
			}
			observed, found, err := provider.ObserveDirectMR(ctx, hosts, poll.Claim())
			if err == nil && found {
				if witnesses != nil {
					err = witnesses.Record(ctx, poll, observed)
				} else if outcome, exact := observed.ForClaim(poll.Claim()); exact {
					err = ledger.RecordNativeMRObservation(ctx, poll, outcome.Remote, outcome.Source, outcome.Value)
				}
			}
			if err != nil && ctx.Err() == nil {
				log.Print("ScyllaDB native MR observer: authorized provider observation unavailable")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
