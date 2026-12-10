package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type EnrollInput struct {
	Code      string `json:"code"`
	Name      string `json:"name"`
	RequestID string `json:"request_id,omitempty"`
	Proof     string `json:"proof,omitempty"`
}
type EnrollCode = storage.RuntimeIssuedEnrollment
type PresenceInput struct {
	Machine string `json:"machine,omitempty"`
	Model   string `json:"model,omitempty"`
}
type Presence struct {
	Instance *InstancePresence `json:"instance,omitempty"`
	Actor
	Machine       string     `json:"machine"`
	Model         string     `json:"model"`
	TaskID        string     `json:"task_id,omitempty"`
	LastUsed      *time.Time `json:"last_used_at,omitempty"`
	LastHeartbeat *time.Time `json:"last_heartbeat_at,omitempty"`
	Expires       time.Time  `json:"expires_at"`
	State         string     `json:"state"`
}

func agentScope(scope string) (string, error) {
	if scope == "" {
		scope = "write"
	}
	if scope != "read" && scope != "write" && scope != "admin" {
		return "", fault("VALIDATION", "Scope must be read, write, or admin.")
	}
	return scope, nil
}

func (s *Store) createAgent(ctx context.Context, actor Actor, in AgentInput, reviewer bool) (IssuedAgent, error) {
	if err := ownerOnly(actor); err != nil {
		return IssuedAgent{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return IssuedAgent{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return IssuedAgent{}, err
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return IssuedAgent{}, err
	}
	cmd := storage.RuntimeAgentCreation{RuntimeAgentDraft: storage.RuntimeAgentDraft{
		ProjectKey: storage.ProjectKey{Project: in.Project}, Name: in.Name, Scope: scope, Reviewer: reviewer,
	}, RequestID: in.RequestID}
	out, err := runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeIssuedCredential, error) {
		return cmd.Record(ctx, receipts, actor.rotationReceiptKey, func(prior storage.RuntimeIssuedCredential) (bool, error) {
			return sqlite.CreatedPrimaryCredentialActive(ctx, tx, prior, hash(prior.Token), s.now().UnixMilli())
		}, func() (storage.RuntimeIssuedCredential, error) {
			created, err := s.issueInTx(ctx, tx, in, reviewer)
			if err != nil {
				return storage.RuntimeIssuedCredential{}, err
			}
			if in.instance != nil {
				if err := sqlite.InsertSessionInstance(ctx, tx, created.ID, in.Project, *in.instance, s.now().UnixMilli()); err != nil {
					return storage.RuntimeIssuedCredential{}, err
				}
			}
			if in.RequestID != "" {
				if err := event(ctx, tx, in.Project, "", created.ID, "agent_created", "active", s.now().UnixMilli()); err != nil {
					return storage.RuntimeIssuedCredential{}, err
				}
			}
			identity := storage.RuntimeActor{ID: created.ID, Project: created.Project, Name: created.Name, Scope: created.Scope, Reviewer: created.Reviewer}
			return storage.InitialAgentCredential(identity, created.Token, created.Expires), nil
		})
	})
	if err != nil {
		return IssuedAgent{}, err
	}
	identity := runtimeActor(out.Actor, "")
	identity.credentialHash, identity.claimReceiptKey = hash(out.Token), claimReceiptKey(out.Token)
	return IssuedAgent{Actor: identity, Token: out.Token, Expires: out.Expires}, nil
}

func (s *Store) issueInTx(ctx context.Context, tx *sql.Tx, in AgentInput, reviewer bool) (IssuedAgent, error) {
	return s.issueAgentInTx(ctx, tx, in, reviewer, randomID("a_"))
}

// issueAgentInTx can activate the principal reserved during registration.
func (s *Store) issueAgentInTx(ctx context.Context, tx *sql.Tx, in AgentInput, reviewer bool, id string) (IssuedAgent, error) {
	if strings.TrimSpace(in.Name) == "" || len(in.Name) > 128 {
		return IssuedAgent{}, fault("VALIDATION", "An Agent name is required.")
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return IssuedAgent{}, err
	}
	key := randomID("mt_")
	out := IssuedAgent{Actor: Actor{ID: id, Project: in.Project, Name: in.Name, Scope: scope, Reviewer: reviewer, credentialHash: hash(key), claimReceiptKey: claimReceiptKey(key)}, Token: key, Expires: s.now().UTC().Add(tokenLifetime)}
	identity := storage.RuntimeActor{ID: id, Project: in.Project, Name: in.Name, Scope: scope, Reviewer: reviewer}
	inserted, err := sqlite.InsertAgent(ctx, tx, identity, out.credentialHash, out.Expires.UnixMilli())
	if err != nil {
		return IssuedAgent{}, err
	}
	if !inserted {
		return IssuedAgent{}, fault("NOT_FOUND", "Project not found.")
	}
	return out, nil
}

func (s *Store) RotateAgent(ctx context.Context, actor Actor, id string) (IssuedAgent, error) {
	return s.rotateAgent(ctx, actor, id, "")
}

func (s *Store) rotateAgent(ctx context.Context, actor Actor, id, requestID string) (IssuedAgent, error) {
	result, err := s.RotateCredentials(ctx, actor, id, RotateCredentialInput{RequestID: requestID})
	if err != nil {
		return IssuedAgent{}, err
	}
	return IssuedAgent{Actor: result.Actor, Token: result.Token, Expires: result.Expires}, nil
}

func (s *Store) CreateEnrollment(ctx context.Context, actor Actor, in AgentInput) (EnrollCode, error) {
	return s.createEnrollment(ctx, actor, in, false)
}

// CreateApprovalEnrollment issues a code that requires Owner approval.
func (s *Store) CreateApprovalEnrollment(ctx context.Context, actor Actor, in AgentInput) (EnrollCode, error) {
	return s.createEnrollment(ctx, actor, in, true)
}

// enrollmentLifetime bounds the lifetime of invitations and submitted registrations.
const enrollmentLifetime = storage.EnrollmentLifetime

func (s *Store) createEnrollment(ctx context.Context, actor Actor, in AgentInput, approval bool) (EnrollCode, error) {
	if err := ownerOnly(actor); err != nil {
		return EnrollCode{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return EnrollCode{}, err
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return EnrollCode{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return EnrollCode{}, err
	}
	cmd := storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{
		ProjectKey: storage.ProjectKey{Project: in.Project}, Scope: scope, Approval: approval,
	}, RequestID: in.RequestID}
	out, err := runKeyedReceiptCommand(ctx, s, actor, cmd.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (EnrollCode, error) {
		now := s.now().UTC()
		return cmd.Record(ctx, receipts, actor.rotationReceiptKey, func(prior EnrollCode) (bool, error) {
			return sqlite.EnrollmentAvailable(ctx, tx, in.Project, scope, hash(prior.Code), approval, now.UnixMilli())
		}, func() (EnrollCode, error) {
			created := EnrollCode{Code: randomID("enroll_"), Expires: now.Add(enrollmentLifetime)}
			inserted, err := sqlite.InsertEnrollment(ctx, tx, in.Project, scope, hash(created.Code), created.Expires.UnixMilli(), approval)
			if err != nil {
				return EnrollCode{}, err
			}
			if !inserted {
				return EnrollCode{}, fault("NOT_FOUND", "Project not found.")
			}
			if cmd.RequestID != "" {
				err = event(ctx, tx, in.Project, "", actor.ID, "enrollment_issued", "active", now.UnixMilli())
			}
			return created, err
		})
	})
	if err != nil {
		return EnrollCode{}, err
	}
	return out, nil
}

func (s *Store) Enroll(ctx context.Context, in EnrollInput) (IssuedAgent, error) {
	if !validOwnerKey(in.Code) {
		return IssuedAgent{}, fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	if in.RequestID != "" || in.Proof != "" {
		return s.enrollWithReceipt(ctx, in)
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (IssuedAgent, error) {
		agent, err := consumeEnrollment(ctx, tx, in, false, s.now().UnixMilli())
		if err != nil {
			return IssuedAgent{}, err
		}
		return s.issueInTx(ctx, tx, agent, false)
	})
}

// consumeEnrollment atomically consumes a code only through its designated flow.
func consumeEnrollment(ctx context.Context, tx *sql.Tx, in EnrollInput, approval bool, now int64) (AgentInput, error) {
	project, scope, err := sqlite.ConsumeEnrollment(ctx, tx, hash(in.Code), approval, now)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	return AgentInput{Project: project, Scope: scope, Name: in.Name}, err
}

// Identify preserves the original Go API for identity and presence.
func (s *Store) Identify(ctx context.Context, actor Actor, p PresenceInput) (Actor, error) {
	report, err := s.ReportIdentity(ctx, actor, p)
	return report.Actor, err
}

// recordHeartbeat updates observed Agent presence as part of a lease action.
func recordHeartbeat(ctx context.Context, tx *sql.Tx, id string, now int64, p PresenceInput) error {
	return sqlite.ObserveAgentHeartbeat(ctx, tx, id, now, storage.RuntimePresence(p))
}

func (s *Store) Agents(ctx context.Context, actor Actor, project string) ([]Presence, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]Presence, error) {
		now := s.now()
		rows, err := sqlite.ListProjectAgentPresence(ctx, tx, project, now.UnixMilli())
		if err != nil {
			return nil, err
		}
		instances, err := sqlite.SessionInstances(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		out := make([]Presence, 0, len(rows))
		for _, row := range rows {
			p := Presence{Instance: instances[row.ID],
				Actor:   Actor{ID: row.ID, Project: project, Name: row.Name, Scope: row.Scope, Reviewer: row.Reviewer},
				Machine: row.Machine, Model: row.Model, TaskID: row.TaskID, LastUsed: row.LastUsed,
				LastHeartbeat: row.LastHeartbeat, Expires: row.Expires, State: "offline",
			}
			switch {
			case p.Instance != nil && p.Instance.ExitedAt != nil:
				p.State = "exited"
			case row.Disabled || !p.Expires.After(now):
				p.State = "disabled"
			case p.Instance != nil && p.LastHeartbeat != nil && now.Sub(*p.LastHeartbeat) >= 45*time.Second:
				p.State = "offline"
			case p.TaskID != "":
				p.State = "doing"
			case p.Instance != nil && p.LastHeartbeat != nil && now.Sub(*p.LastHeartbeat) < 45*time.Second:
				p.State = "online"
			case p.Instance == nil && p.LastUsed != nil && now.Sub(*p.LastUsed) < 5*time.Minute:
				p.State = "online"
			}
			out = append(out, p)
		}
		return out, nil
	})
}
