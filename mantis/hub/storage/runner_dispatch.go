// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// KeyedDispatchPrefix marks dispatches whose platform supports retry-safe creation.
const KeyedDispatchPrefix = "d1_"

// ProjectAutoRunnerTarget authorizes a queue scoped to the platform project
// instead of naming one concrete Runner in a dispatch binding.
const ProjectAutoRunnerTarget = "project-auto"

// NewRunnerDispatchKey matches the execution platform's lowercase dispatch key contract.
func NewRunnerDispatchKey() string {
	var key [32]byte
	_, _ = rand.Read(key[:])
	return KeyedDispatchPrefix + hex.EncodeToString(key[:])
}

// DispatchBinding is the project Owner's authorized execution target.
type DispatchBinding struct {
	ID              string `json:"id,omitempty"`
	Project         string `json:"project"`
	BaseURL         string `json:"base_url"`
	PlatformProject string `json:"platform_project"`
	WorkflowID      string `json:"workflow_id"`
	RunnerID        string `json:"runner_id"`
	Enabled         bool   `json:"enabled"`
	Version         int    `json:"version,omitempty"`
	RequestID       string `json:"request_id,omitempty" db:"-" bson:"-"`
}

// Dispatch identifies one task attempt and its associated upstream run.
type Dispatch struct {
	TaskID          string           `json:"task_id"`
	Attempt         int              `json:"attempt"`
	RunID           string           `json:"run_id,omitempty"`
	Status          string           `json:"status"`
	Title           string           `json:"title"`
	Start           bool             `json:"start"`
	Key             string           `json:"dispatch_key,omitempty"`
	Target          *DispatchBinding `json:"target,omitempty"`
	Input           string           `json:"execution_input,omitempty"`
	InputDigest     string           `json:"input_digest,omitempty"`
	CancelRequested bool             `json:"cancel_requested,omitempty"`
	ReleasePending  bool             `json:"release_pending,omitempty"`
	Automatic       bool             `json:"automatic,omitempty"`
	Reconciling     bool             `json:"reconciling,omitempty"`
}

func (d Dispatch) KeyedCreation() bool { return strings.HasPrefix(d.Key, KeyedDispatchPrefix) }

func (d Dispatch) Terminal() bool {
	return d.Status == "succeeded" || d.Status == "failed" || d.Status == "cancelled"
}

func RunnerDispatchInput(ref RunnerDispatchRef, task string, attempt int, title string) string {
	return fmt.Sprintf("Mantis Hub task %s (project %s, attempt %d, dispatch %s)\n\n%s", task, ref.Project, attempt, ref.RequestID, title)
}

type RunnerDispatchRef struct {
	ProjectKey
	RequestID string
}

// MatchesInput binds a dispatch reply to its original immutable execution input.
func (ref RunnerDispatchRef) MatchesInput(d Dispatch) bool {
	prefix := RunnerDispatchInput(ref, d.TaskID, d.Attempt, "")
	digest := sha256.Sum256([]byte(d.Input))
	return strings.HasPrefix(d.Input, prefix) && d.InputDigest == hex.EncodeToString(digest[:])
}

type RunnerDispatchReservation struct {
	TaskClaimCommand
	BaseURL, PlatformProject, WorkflowID, BindingID string
	BindingVersion                                  int
	SQLiteRequestFingerprint                        string `json:"-"`
}

// RunnerReservationFingerprint preserves the normalized PostgreSQL command
// when a settled dispatch is replayed through a different storage engine.
func RunnerReservationFingerprint(in RunnerDispatchReservation) (string, error) {
	in.Labels = append([]string{}, in.Labels...)
	slices.Sort(in.Labels)
	in.Labels = slices.Compact(in.Labels)
	raw, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

type RunnerDispatchWork struct {
	Dispatch   Dispatch
	ClaimID    string
	CanAdvance bool
}

// ReleaseAbandonedRunnerClaim gives a cancelled caller a short cleanup window.
// release must match the original claim so it cannot clear a successor's lease.
// The original commit result remains unknown even if cleanup succeeds.
func ReleaseAbandonedRunnerClaim(ctx context.Context, uncertain error, release func(context.Context) error) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := release(cleanup); err != nil {
		return errors.Join(uncertain, err)
	}
	return uncertain
}

type RunnerTaskDispatch struct {
	Targets   []DispatchBinding
	Dispatch  *Dispatch
	RequestID string
	Evidence  string
	CanResume bool
}

// AutoDispatchPolicy delegates automatic selection to an existing project Agent.
type AutoDispatchPolicy struct {
	Project        string `json:"project"`
	BindingID      string `json:"binding_id,omitempty"`
	BindingVersion int    `json:"binding_version,omitempty"`
	AgentID        string `json:"agent_id,omitempty"`
	Enabled        bool   `json:"enabled"`
	RequestID      string `json:"request_id,omitempty" db:"-" bson:"-"`
}

// AutomaticRunnerWork carries the observed policy and pinned target. The
// authority resolves the Agent credential when it reserves the task.
type AutomaticRunnerWork struct {
	ProjectKey
	Target        DispatchBinding
	AgentID       string
	PolicyVersion int64
}

// RunnerObservation comes from a verified platform response in the service.
type RunnerObservation struct {
	RunID, Status, Evidence string
}

// RunnerExecutions owns manual dispatch and reconciliation independent of scheduling policy.
type RunnerExecutions interface {
	PutRunnerBinding(context.Context, ProjectKey, string, DispatchBinding) (DispatchBinding, error)
	ReserveRunnerDispatch(context.Context, RunnerDispatchReservation) (*Dispatch, error)
	ResumeRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, credential string) (Dispatch, error)
	BeginRunnerControl(ctx context.Context, ref RunnerDispatchRef, credential, platform string, cancel bool) (Dispatch, error)
	ApplySettledRunnerControl(ctx context.Context, ref RunnerDispatchRef, credential, action string, verified Dispatch) (Dispatch, error)
	ReadRunnerTaskDispatch(ctx context.Context, task TaskAccess) (RunnerTaskDispatch, error)
	PendingRunnerDispatches(ctx context.Context, tenant, platform string) ([]RunnerDispatchRef, error)
	ClaimRunnerDispatch(ctx context.Context, platform string, ref RunnerDispatchRef) (RunnerDispatchWork, error)
	MayStartRunnerDispatch(ctx context.Context, platform string, ref RunnerDispatchRef, claim string) (bool, error)
	ReleaseRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string) error
	ObserveRunnerDispatch(ctx context.Context, ref RunnerDispatchRef, claim string, observed RunnerObservation) (Dispatch, error)
}

type RunnerDispatches interface {
	RunnerExecutions
	ReadRunnerAutoPolicy(ctx context.Context, key ProjectKey, credential string) (AutoDispatchPolicy, error)
	PutRunnerAutoPolicy(ctx context.Context, key ProjectKey, credential string, in AutoDispatchPolicy) (AutoDispatchPolicy, error)
	AutomaticRunnerWork(ctx context.Context, tenant, platform, afterProject string) ([]AutomaticRunnerWork, error)
	ReserveAutomaticRunnerDispatch(context.Context, AutomaticRunnerWork) (RunnerDispatchRef, error)
}
