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
	syncer := tracker.NewService()
	return func(worker context.Context) { runScyllaNativeMRObserver(worker, ledger, hosts, syncer) }, nil
}

func runScyllaNativeMRObserver(ctx context.Context, ledger *scylladb.NativeMRObservationsRepo, hosts tracker.DirectMRHostAuthority,
	provider *tracker.Service,
) {
	const pageInterval = 5 * time.Second
	const staleAfter = 5 * time.Minute
	ticker := time.NewTicker(pageInterval)
	defer ticker.Stop()
	var cursor scylladb.NativeMRDiscoveryCursor
	for ctx.Err() == nil {
		polls, err := ledger.NextNativeMRPolls(ctx, &cursor, time.Now().UTC().Add(-staleAfter))
		if err != nil && ctx.Err() == nil {
			log.Print("ScyllaDB native MR observer: some candidates could not be verified")
		}
		for _, poll := range polls {
			if ctx.Err() != nil {
				return
			}
			observed, found, err := provider.ObserveDirectMR(ctx, hosts, poll.Claim())
			if err == nil && found {
				err = ledger.RecordNativeMRObservation(ctx, poll, observed.Remote, observed.Source, observed.Value)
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
