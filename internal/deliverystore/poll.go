// SPDX-License-Identifier: GPL-3.0-only

package deliverystore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

// PollClaim binds a remote key to the original local registration.
type PollClaim struct {
	Row                                        domain.MRDeliveryState
	ProjectID, RepositoryID, RunID, WorkBranch string
}

type PollLedger interface {
	DiscoverMRPage(context.Context, string, int) ([]PollClaim, string, error)
	PendingMRPage(context.Context, time.Time, domain.MRDeliveryKey, int) ([]PollClaim, error)
	MRClaimAuthorized(context.Context, PollClaim, string) (bool, error)
	RecordMRPoll(context.Context, PollClaim, string, string, string, time.Time, time.Time) error
}
