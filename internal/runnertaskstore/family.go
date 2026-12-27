// SPDX-License-Identifier: GPL-3.0-only

package runnertaskstore

import (
	"context"
	"errors"
	"io"
	"time"

	"agentflow/internal/domain"
)

var ErrRunnerSessionChanged = errors.New("runner session changed")

// FamilyOffer identifies an exact task and lease generation before the
// Runner receives its executable input.
type FamilyOffer struct {
	RootID     string `json:"rootId"`
	TaskID     string `json:"taskId"`
	Generation int    `json:"generation"`
}

// FamilyClaim is reused when retrying the claim or reporting work. The
// repository binds the operation to the authenticated Runner session.
type FamilyClaim struct {
	FamilyOffer
	Operation string `json:"operation"`
}

// FamilyRunnerTasks is an optional native protocol. Ordinary Runner task
// stores continue to handle the existing task queue.
type FamilyRunnerTasks interface {
	FamilyTasksEnabled() bool
	OfferFamilyTask(context.Context, domain.Runner, int64) (FamilyOffer, int64, error)
	ClaimFamilyTask(context.Context, domain.Runner, FamilyClaim, time.Duration) (domain.RunnerTask, error)
	StartFamilyTask(context.Context, domain.Runner, FamilyClaim) error
	RenewFamilyTask(context.Context, domain.Runner, FamilyClaim, time.Time, time.Duration) (time.Time, error)
	ControlFamilyTask(context.Context, domain.Runner, FamilyClaim) (domain.RunnerTask, error)
	CompleteFamilyTask(context.Context, domain.Runner, FamilyClaim, domain.RunnerTask) error
	AppendFamilyTaskEvents(context.Context, domain.Runner, FamilyClaim, []domain.RunnerTaskEvent) (int, error)
	UploadFamilyTaskOutput(context.Context, domain.Runner, FamilyClaim, string, io.Reader) (domain.ArtifactBlob, error)
}
