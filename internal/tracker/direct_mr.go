// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"net/http"
	"net/netip"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
)

type directMRHostPolicy interface {
	PlatformGitHTTPSAddresses(context.Context, string) ([]netip.Addr, error)
}

type DirectMRHostAuthority interface {
	directMRHostPolicy
	MRHostCredential(context.Context, int64, string, string) (domain.GitHTTPCredentialSecret, bool, error)
	MRHostAuthorizationKey(context.Context, int64, string, string) (string, error)
}

type DirectMRObservation struct {
	claim    deliverystore.PollClaim
	evidence DirectMRProviderEvidence
}

type DirectMRProviderEvidence struct {
	Remote, Source, Host, Platform, AuthorizationKey string
	RepositoryID                                     int64
	Value                                            deliverystore.MRObservation
}

// ForClaim releases the complete outcome only for the claim checked by the adapter.
func (o DirectMRObservation) ForClaim(claim deliverystore.PollClaim) (DirectMRProviderEvidence, bool) {
	if o.evidence.RepositoryID <= 0 || o.claim != claim {
		return DirectMRProviderEvidence{}, false
	}
	return o.evidence, true
}

// NewDirectMRService permits a caller to provide an HTTP transport for the
// direct provider adapter. A nil transport uses the production pinned egress.
func NewDirectMRService(transport http.RoundTripper) *Service {
	s := NewService()
	s.directMRTransport = transport
	return s
}

// ObserveDirectMR uses the same credential, strict provider response checks,
// and pinned egress as fixed MR polling. The caller owns the scoped claim and
// its durable commit; a changed host approval or token invalidates the fetch.
func (s *Service) ObserveDirectMR(ctx context.Context, hosts DirectMRHostAuthority, claim deliverystore.PollClaim) (DirectMRObservation, bool, error) {
	var zero DirectMRObservation
	row := claim.Row
	project, iid, canonical, ok := domain.ParseDeliveryMRURL(row.MRURL)
	if !ok || project != row.MRProject || iid != row.MRIID || canonical != row.MRURL || row.RegisteredBy <= 0 ||
		claim.RunID == "" || !domain.ValidGitBranchName(claim.WorkBranch) || claim.Integration != (deliverystore.Integration{}) {
		return zero, false, nil
	}
	platform, host, path, ok := externalTarget(project)
	if !ok {
		return zero, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	key, err := hosts.MRHostAuthorizationKey(ctx, row.RegisteredBy, host, platform)
	if err != nil || key == "" {
		return zero, false, err
	}
	cred, found, err := hosts.MRHostCredential(ctx, row.RegisteredBy, host, platform)
	if err != nil || !found || cred.Host != host || cred.Platform != platform || cred.Token == "" {
		return zero, false, err
	}
	checked := time.Now().UTC()
	lookup := func(ctx context.Context, target string) ([]netip.Addr, error) {
		return fixedMRAddresses(ctx, hosts, host, platform, target)
	}
	observed, err := s.externalObservation(ctx, lookup, cred, row, path, true)
	if err != nil || observed.source != claim.WorkBranch || observed.repositoryID <= 0 {
		return zero, false, err
	}
	current, err := hosts.MRHostAuthorizationKey(ctx, row.RegisteredBy, host, platform)
	if err != nil || current != key {
		return zero, false, err
	}
	return DirectMRObservation{claim: claim, evidence: DirectMRProviderEvidence{
		Remote: "https://" + host + "/" + path, Source: observed.source, Host: host, Platform: platform,
		AuthorizationKey: key, RepositoryID: observed.repositoryID,
		Value: deliverystore.MRObservation{State: observed.state, Target: observed.target, MergedAt: observed.mergedAt,
			CheckedAt: checked, Merge: observed.merge},
	}}, true, nil
}
