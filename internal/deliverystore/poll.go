// SPDX-License-Identifier: GPL-3.0-only

package deliverystore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

// PollClaim binds a remote key to the original local registration.
type PollClaim struct {
	Integration                                Integration
	Row                                        domain.MRDeliveryState
	ProjectID, RepositoryID, RunID, WorkBranch string
}

type PollLedger interface {
	DiscoverMRPage(context.Context, string, int) ([]PollClaim, string, error)
	PendingMRPage(context.Context, time.Time, domain.MRDeliveryKey, int) ([]PollClaim, error)
	MRClaimAuthorized(context.Context, PollClaim, string) (bool, error)
	RecordMRObservation(context.Context, PollClaim, string, MRObservation) error
}

// MergeCoordinates binds a same-repository merge candidate to its source and provider repository.
type MergeCoordinates struct {
	ProjectID int64  `bson:"project_id"`
	SourceSHA string `bson:"source_sha"`
	MergeSHA  string `bson:"merge_sha"`
}

func CanonicalSHA(s string) bool {
	if len(s) != 40 || s == "0000000000000000000000000000000000000000" {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

type Integration struct {
	Merge   MergeCoordinates `bson:"merge"`
	Default string           `bson:"default"`
	Target  string           `bson:"target"`
}

func (i Integration) Valid() bool {
	m := i.Merge
	return m.ProjectID > 0 && CanonicalSHA(m.SourceSHA) && CanonicalSHA(m.MergeSHA) && m.SourceSHA != m.MergeSHA &&
		domain.ValidGitBranchName(i.Default) && domain.ValidGitBranchName(i.Target) && i.Default != i.Target
}

// No credential material is stored in delivery documents.
type HostRevision struct {
	Approval     string `bson:"approval"`
	CredentialNS int64  `bson:"credential_ns"`
}

// MainlineCheck records the observed tip, including authoritative negative
// results. Unknown responses must never replace an earlier observation.
type MainlineCheck struct {
	Authority    HostRevision `bson:"authority"`
	Branch       string       `bson:"branch"`
	Tip          string       `bson:"tip"`
	Base         string       `bson:"base"`
	Commit       string       `bson:"commit"`
	FirstParent  string       `bson:"first_parent"`
	SourceParent string       `bson:"source_parent"`
	ObservedNS   int64        `bson:"observed_ns"`
}

func (p MainlineCheck) Valid(i Integration) bool {
	return i.Valid() && p.Authority.Approval != "" && p.Authority.CredentialNS > 0 && p.ObservedNS > 0 &&
		p.Branch == i.Default && p.Commit == i.Merge.MergeSHA && p.SourceParent == i.Merge.SourceSHA &&
		CanonicalSHA(p.FirstParent) && p.FirstParent != p.SourceParent && p.FirstParent != p.Commit &&
		CanonicalSHA(p.Tip) && CanonicalSHA(p.Base)
}

type MRObservation struct {
	State, Target       string
	MergedAt, CheckedAt time.Time
	Merge               MergeCoordinates
	Check               MainlineCheck
}
