// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const runnerBindingCollection = "runner_bindings"
const runnerDispatchCollection = "runner_dispatches"

var _ storage.RunnerDispatches = (*Store)(nil)

// RunnerDispatches exposes the native Runner storage contract to the Hub.
func (s *Store) RunnerDispatches() storage.RunnerDispatches { return s }

type runnerBindingID struct {
	Scope   projectID `bson:",inline"`
	Binding string    `bson:"binding"`
}

type runnerBinding struct {
	ID    runnerBindingID         `bson:"_id"`
	Value storage.DispatchBinding `bson:"value"`
}

type runnerDispatchID struct {
	Scope   projectID `bson:",inline"`
	Request string    `bson:"request"`
}

type runnerDispatch struct {
	ID                runnerDispatchID `bson:"_id"`
	Value             storage.Dispatch `bson:"value"`
	Agent             string           `bson:"agent"`
	CredentialDigest  string           `bson:"credential_digest"`
	Fingerprint       string           `bson:"fingerprint"`
	Generation        int64            `bson:"generation"`
	Work              *runnerWork      `bson:"work,omitempty"`
	Evidence          string           `bson:"evidence,omitempty"`
	ResultDigest      string           `bson:"result_evidence_sha256,omitempty"`
	TerminalResponse  []byte           `bson:"terminal_response,omitempty"`
	AutoPolicyVersion int64            `bson:"auto_policy_version,omitempty"`
}

type runnerWork struct {
	ClaimDigest         string    `bson:"claim_digest,omitempty"`
	Until               time.Time `bson:"until"`
	ProgressObservation string    `bson:"progress_observation,omitempty"`
}

type runnerOccupation struct {
	Request    string `bson:"request"`
	Attempt    int64  `bson:"attempt"`
	Generation int64  `bson:"generation"`
}

func validRunnerEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		len(raw) > 512 || strings.TrimRight(raw, "/") != raw {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))
}

func validRunnerRef(ref storage.RunnerDispatchRef) bool {
	return validProjectKey(ref.ProjectKey) && identifier.MatchString(ref.RequestID)
}

func runnerRefID(ref storage.RunnerDispatchRef) runnerDispatchID {
	return runnerDispatchID{Scope: keyForProject(ref.ProjectKey), Request: ref.RequestID}
}

func runnerBindingFilter(key projectID, platform, platformProject, workflow string) bson.D {
	return append(projectTaskFilter(key), bson.E{Key: "value.baseurl", Value: platform},
		bson.E{Key: "value.platformproject", Value: platformProject}, bson.E{Key: "value.workflowid", Value: workflow})
}

// PutRunnerBinding creates or versions an Owner-authorized execution target.
func (s *Store) PutRunnerBinding(ctx context.Context, key storage.ProjectKey, credential string, in storage.DispatchBinding) (storage.DispatchBinding, error) {
	var empty storage.DispatchBinding
	if !validProjectKey(key) || in.Project != key.Project || in.ID != "" || in.Version != 0 || !validRunnerEndpoint(in.BaseURL) ||
		!identifier.MatchString(in.PlatformProject) || !identifier.MatchString(in.WorkflowID) || !identifier.MatchString(in.RunnerID) {
		return empty, fault("VALIDATION", "Use valid project, platform URL, workflow and Runner identifiers.")
	}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, _ bool) (storage.DispatchBinding, error) {
		owner, project, err := s.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func(in storage.DispatchBinding) (storage.DispatchBinding, error) {
			filter := runnerBindingFilter(project.ID, in.BaseURL, in.PlatformProject, in.WorkflowID)
			prior, err := s.storeRunnerBinding(ctx, project.ID, filter, in)
			if err != nil {
				return empty, err
			}
			return prior, s.appendLeaseEvent(ctx, &project, "", owner.ID, "dispatch_binding_updated", "")
		})
	})
}

func (s *Store) storeRunnerBinding(ctx context.Context, project projectID, filter bson.D, in storage.DispatchBinding) (storage.DispatchBinding, error) {
	var row runnerBinding
	collection := s.db.Collection(runnerBindingCollection)
	err := collection.FindOne(ctx, filter).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		in.ID, in.Version = "b_"+rand.Text(), 1
		_, err := collection.InsertOne(ctx, runnerBinding{ID: runnerBindingID{Scope: project, Binding: in.ID}, Value: in})
		return in, err
	}
	if err != nil {
		return storage.DispatchBinding{}, err
	}
	if !validStoredBinding(row, project) {
		return storage.DispatchBinding{}, errors.New("MongoDB Runner binding has invalid coordinates")
	}
	if row.Value.RunnerID == in.RunnerID && row.Value.Enabled == in.Enabled {
		return row.Value, nil
	}
	if row.Value.Version == math.MaxInt {
		return storage.DispatchBinding{}, errors.New("MongoDB Runner binding version is exhausted")
	}
	in.ID, in.Version = row.Value.ID, row.Value.Version+1
	_, err = collection.UpdateByID(ctx, row.ID, bson.D{{Key: "$set", Value: bson.D{{Key: "value", Value: in}}}})
	return in, err
}

func validStoredBinding(binding runnerBinding, project projectID) bool {
	b := binding.Value
	return binding.ID.Scope == project && binding.ID.Binding == b.ID && b.Project == project.Project && b.Version > 0
}

// ReserveRunnerDispatch commits one task lease, immutable dispatch key and pending work.
func (s *Store) ReserveRunnerDispatch(ctx context.Context, in storage.RunnerDispatchReservation) (*storage.Dispatch, error) {
	if err := normalizeClaim(&in.TaskClaimCommand); err != nil {
		return nil, err
	}
	if in.RequestID == "" || !validRunnerEndpoint(in.BaseURL) || !identifier.MatchString(in.PlatformProject) ||
		!identifier.MatchString(in.WorkflowID) || (in.BindingID != "" && (!identifier.MatchString(in.BindingID) || in.BindingVersion <= 0)) ||
		(in.BindingID == "" && in.BindingVersion != 0) {
		return nil, fault("VALIDATION", "A dispatch request ID, platform project and workflow are required.")
	}
	fingerprint, err := storage.RunnerReservationFingerprint(in)
	if err != nil {
		return nil, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), in.RequestID, func(ctx context.Context, recoverOnly bool) (*storage.Dispatch, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return nil, err
		}
		id := runnerDispatchID{Scope: project.ID, Request: in.RequestID}
		digest := digestCredential(in.Credential)
		prior, err := s.readRunnerDispatch(ctx, id)
		if err == nil {
			if prior.Agent != actor.ID || prior.CredentialDigest != digest || prior.Fingerprint != fingerprint || prior.Value.Automatic {
				return nil, fault("CONFLICT", "This dispatch request is associated with another Agent or target.")
			}
			return &prior.Value, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		emptyReceipt, err := in.EmptyReceipt(actor.ID, digest)
		if err != nil {
			return nil, err
		}
		receipts := credentialReceipts{store: s, tenant: in.Tenant}
		if found, err := emptyReceipt.Read(ctx, receipts); err != nil || found {
			return nil, err
		}
		if recoverOnly {
			return nil, errMutationReceiptUnconfirmed
		}
		target, err := s.enabledRunnerBinding(ctx, project.ID, in)
		if err != nil {
			return nil, err
		}
		task, err := s.selectClaimTask(ctx, in.TaskClaimCommand, &project, actor.ID)
		if err != nil {
			return nil, err
		}
		if task == nil {
			return nil, emptyReceipt.Save(ctx, receipts)
		}
		lease, err := s.issueLease(ctx, &project, *task, actor.ID, id.Request)
		if err != nil {
			return nil, err
		}
		return s.insertRunnerDispatch(ctx, project, id, *lease, target, task.Value.Title, digest, fingerprint, 0)
	})
}

func (s *Store) enabledRunnerBinding(ctx context.Context, project projectID, in storage.RunnerDispatchReservation) (storage.DispatchBinding, error) {
	filter := append(runnerBindingFilter(project, in.BaseURL, in.PlatformProject, in.WorkflowID), bson.E{Key: "value.enabled", Value: true})
	var row runnerBinding
	err := s.db.Collection(runnerBindingCollection).FindOne(ctx, filter).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row.Value, fault("FORBIDDEN", "No enabled binding for the requested execution target.")
	}
	if err != nil {
		return row.Value, err
	}
	if !validStoredBinding(row, project) || !row.Value.Enabled {
		return row.Value, errors.New("MongoDB Runner binding is invalid")
	}
	if in.BindingID != "" && (in.BindingID != row.Value.ID || in.BindingVersion != row.Value.Version) {
		return row.Value, fault("CONFLICT", "The dispatch binding was updated. Reload it before submitting.")
	}
	return row.Value, nil
}

// insertRunnerDispatch commits the pinned target and first outbox deadline.
func (s *Store) insertRunnerDispatch(ctx context.Context, project projectState, id runnerDispatchID, lease storage.TaskLease, target storage.DispatchBinding,
	title, credential, fingerprint string, policyVersion int64) (*storage.Dispatch, error) {
	d := storage.Dispatch{TaskID: lease.TaskID, Attempt: int(lease.Attempt), Status: "submitting", Title: title,
		Key: storage.NewRunnerDispatchKey(), Target: &target, Automatic: policyVersion > 0}
	d.Input = fmt.Sprintf("Mantis Hub task %s (project %s, attempt %d, dispatch %s)\n\n%s", d.TaskID, id.Scope.Project, d.Attempt, id.Request, d.Title)
	d.InputDigest = digestCredential(d.Input)
	row := runnerDispatch{ID: id, Value: d, Agent: lease.AgentID, CredentialDigest: credential, Fingerprint: fingerprint,
		Generation: lease.LeaseGeneration, Work: &runnerWork{Until: project.LeaseClock}, AutoPolicyVersion: policyVersion}
	if _, err := s.db.Collection(runnerDispatchCollection).InsertOne(ctx, row); err != nil {
		return nil, err
	}
	d.Start = true
	return &d, nil
}

func (s *Store) readRunnerDispatch(ctx context.Context, id runnerDispatchID) (runnerDispatch, error) {
	var row runnerDispatch
	err := s.db.Collection(runnerDispatchCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if err == nil && (row.ID != id || !identifier.MatchString(row.Value.TaskID) || !identifier.MatchString(row.Agent) ||
		row.Value.Attempt < 1 || row.Generation < 1 || !row.Value.KeyedCreation() ||
		row.Value.Automatic != (row.AutoPolicyVersion > 0) ||
		!storage.ValidSHA256(row.CredentialDigest) || row.Value.Target == nil || row.Value.Target.Project != id.Scope.Project) {
		err = errors.New("MongoDB Runner dispatch has invalid coordinates")
	}
	return row, err
}

func (s *Store) requireRunnerDispatch(ctx context.Context, id runnerDispatchID) (runnerDispatch, error) {
	row, err := s.readRunnerDispatch(ctx, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = fault("NOT_FOUND", "Runner dispatch not found in this project.")
	}
	return row, err
}

func (row runnerDispatch) ownsTask(task taskDocument) bool {
	ref := runnerOccupation{Request: row.ID.Request, Attempt: int64(row.Value.Attempt), Generation: row.Generation}
	return task.Runner != nil && *task.Runner == ref && task.Value.Status == "doing" &&
		task.Value.Attempt == ref.Attempt && task.Value.Generation == ref.Generation && task.Value.Holder == row.Agent
}

func runnerStillOccupied() error {
	return fault("NOT_CLAIMABLE", "Reconcile the active Runner execution before moving this task.")
}

func unoccupiedRunnerTask() bson.E {
	return bson.E{Key: "runner_occupation", Value: bson.D{{Key: "$exists", Value: false}}}
}
