// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"errors"
	"log"
	"net/netip"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
)

type MRHostAuthority interface {
	MRHostRevision(context.Context, int64, string, string) (deliverystore.HostRevision, error)
	MRHostCredential(context.Context, int64, string, string) (domain.GitHTTPCredentialSecret, bool, error)
	PlatformGitHTTPSAddresses(context.Context, string) ([]netip.Addr, error)
}

// RunFixedMRPoll runs synchronously so worker shutdown joins in-flight requests.
func (s *Service) RunFixedMRPoll(ctx context.Context, ledger deliverystore.PollLedger, hosts MRHostAuthority) {
	ticker := time.NewTicker(mrDeliverySyncInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := s.pollFixedMRs(ctx, ledger, hosts); err != nil && ctx.Err() == nil {
			log.Print("MR poll: ledger scan failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) pollFixedMRs(ctx context.Context, ledger deliverystore.PollLedger, hosts MRHostAuthority) error {
	const size = 64
	before := time.Now().UTC().Add(-mrDeliveryStaleAfter)
	visit := func(rows []deliverystore.PollClaim) {
		for _, c := range rows {
			if ctx.Err() != nil {
				return
			}
			if err := s.pollFixedMR(ctx, ledger, hosts, c); err != nil && ctx.Err() == nil {
				log.Print("MR poll: registration or host observation unavailable")
			}
		}
	}
	var after domain.MRDeliveryKey
	for ctx.Err() == nil {
		rows, err := ledger.PendingMRPage(ctx, before, after, size)
		if err != nil {
			return err
		}
		visit(rows)
		if len(rows) < size {
			break
		}
		last := rows[len(rows)-1].Row
		after = domain.MRDeliveryKey{Project: last.MRProject, IID: last.MRIID}
	}
	var runID string
	for ctx.Err() == nil {
		rows, next, err := ledger.DiscoverMRPage(ctx, runID, size)
		if err != nil {
			return err
		}
		visit(rows)
		if next == "" {
			break
		}
		runID = next
	}
	return ctx.Err()
}

func (s *Service) pollFixedMR(ctx context.Context, ledger deliverystore.PollLedger, hosts MRHostAuthority, c deliverystore.PollClaim) error {
	row := c.Row
	project, iid, canonical, ok := domain.ParseDeliveryMRURL(row.MRURL)
	if !ok || project != row.MRProject || iid != row.MRIID || canonical != row.MRURL || row.RegisteredBy <= 0 {
		return nil
	}
	platform, host, path, ok := externalTarget(project)
	if !ok {
		return nil
	}
	remote := "https://" + host + "/" + path
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	authorized, err := ledger.MRClaimAuthorized(ctx, c, remote)
	if err != nil || !authorized {
		return err
	}
	var revision deliverystore.HostRevision
	if c.Integration != (deliverystore.Integration{}) {
		if platform != domain.GitPlatformGitLab && platform != domain.GitPlatformGitHub || c.RunID == "" || !c.Integration.Valid() || row.State != "merged" || row.TargetBranch != c.Integration.Target || row.MergedAt.IsZero() {
			return nil
		}
		revision, err = hosts.MRHostRevision(ctx, row.RegisteredBy, host, platform)
		if err != nil || revision.Approval == "" || revision.CredentialNS <= 0 {
			return err
		}
	}
	cred, found, err := hosts.MRHostCredential(ctx, row.RegisteredBy, host, platform)
	if err != nil || !found || cred.Host != host || cred.Platform != platform || cred.Token == "" {
		return err
	}
	checked := time.Now().UTC()
	lookup := func(ctx context.Context, target string) ([]netip.Addr, error) {
		return fixedMRAddresses(ctx, hosts, host, platform, target)
	}
	o, err := s.externalObservation(ctx, lookup, cred, row, path, true)
	if err != nil {
		return err
	}
	if c.RunID != "" && (c.WorkBranch == "" || o.source != c.WorkBranch) {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	obs := deliverystore.MRObservation{State: o.state, Target: o.target, MergedAt: o.mergedAt, CheckedAt: checked, Merge: o.merge}
	if c.Integration != (deliverystore.Integration{}) {
		if o.state != row.State || o.target != row.TargetBranch || !o.mergedAt.Equal(row.MergedAt) || o.merge != c.Integration.Merge {
			return nil
		}
		verify := s.gitLabMainline
		if platform == domain.GitPlatformGitHub {
			verify = s.gitHubMainline
		}
		check, err := verify(ctx, lookup, cred, path, c.Integration, revision)
		if err != nil || !check.Valid(c.Integration) {
			return err
		}
		current, err := hosts.MRHostRevision(ctx, row.RegisteredBy, host, platform)
		if err != nil || current != revision {
			return err
		}
		obs.Check = check
	}
	return ledger.RecordMRObservation(ctx, c, remote, obs)
}

// GitHub.com uses a distinct API authority. Keep any explicit address pins
// for that authority and use public-only egress when there are none.
// Other providers always require a current, nonempty approved address list.
func fixedMRAddresses(ctx context.Context, hosts directMRHostPolicy, host, platform, target string) ([]netip.Addr, error) {
	authority, err := domain.HTTPSHostScope(target)
	if err != nil {
		return nil, err
	}
	public := host == "github.com" && platform == domain.GitPlatformGitHub
	if public && authority != "api.github.com" || !public && authority != host {
		return nil, errors.New("unexpected MR authority")
	}
	addresses, err := hosts.PlatformGitHTTPSAddresses(ctx, target)
	if err == nil && !public && len(addresses) == 0 {
		return nil, errors.New("MR host approval withdrawn")
	}
	return addresses, err
}
