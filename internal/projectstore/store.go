// SPDX-License-Identifier: GPL-3.0-only

// Package projectstore defines the persistence contract for execution projects
// and their membership.
package projectstore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sort"
	"time"

	"agentflow/internal/domain"
)

// AuthorizationReader projects project ownership and roles without reading
// project settings or credentials. Missing records and read failures differ.
type AuthorizationReader interface {
	ProjectMembership(id string) (domain.Project, bool, error)
	ProjectMemberships(ids []string) (map[string]domain.Project, error)
	ReadableProjectIDs(userID int64) (map[string]bool, error)
}

// TeamStore covers the projects and membership routes served by fixed execution.
type TeamStore interface {
	AuthorizationReader
	// Projects lists live projects. Project also reads archived projects.
	Projects() []domain.Project
	Project(id string) (domain.Project, bool)
	// PutProject preserves an omitted roster. Replacing an existing roster
	// atomically compares MembersVersion and returns a conflict on mismatch.
	PutProject(project domain.Project) error
	SetProjectArchived(id string, at *time.Time, by int64) error

	CreateProjectJoinRequest(projectID string, userID int64, role, reason string) (domain.ProjectJoinRequest, error)
	ProjectJoinRequest(id int64) (domain.ProjectJoinRequest, bool)
	ProjectJoinRequests(projectIDs []string, userID int64, status string) ([]domain.ProjectJoinRequest, error)
	// ReviewProjectJoinRequest rechecks reviewer authority and records an
	// approval and its membership change atomically.
	ReviewProjectJoinRequest(id, reviewerID int64, admin, approve bool, role string) (domain.ProjectJoinRequest, error)
	WithdrawProjectJoinRequest(id, userID int64) (domain.ProjectJoinRequest, error)
}

// BusinessDomainCatalog supplies the directory validated by project assignments.
// A nil expected timestamp creates only. An edit compares the stored revision.
type BusinessDomainCatalog interface {
	BusinessDomains() ([]domain.BusinessDomain, error)
	BusinessDomain(id string) (domain.BusinessDomain, error)
	PutBusinessDomain(item domain.BusinessDomain, expectedUpdatedAt *time.Time) error
}

// BusinessReportActor is resolved by the authenticated execution transport.
// Persisted platform roles and business-domain permissions are read by the
// report store in the same snapshot as the report evidence.
type BusinessReportActor struct {
	UserID           int64
	LoginName        string
	AllowlistedAdmin bool
}

type BusinessDomains interface {
	SetProjectBusinessDomain(projectID, expectedID, targetID string, actorID int64, reason string, ownerOnly bool) error
	ProjectBusinessDomainHistory(projectID string) ([]domain.BusinessDomainAssignment, error)
}

type Store interface {
	TeamStore
	BusinessDomains
}

// MembersVersion preserves the version used by existing execution clients.
func MembersVersion(ownerID int64, members []domain.ProjectMember) string {
	ordered := append([]domain.ProjectMember(nil), members...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].UserID < ordered[j].UserID })
	h := sha256.New()
	fmt.Fprintf(h, "owner:%d\n", ownerID)
	for _, member := range ordered {
		role, _ := domain.NormalizeProjectMemberRole(member.Role)
		fmt.Fprintf(h, "%d:%s\n", member.UserID, role)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// EvaluationPolicies returns a project's evaluation policy. A missing
// project uses the historical default policy; a read failure is reported.
type EvaluationPolicies interface {
	ReadRunEvalPolicy(projectID string) (domain.RunEvalPolicy, error)
}

type EvolutionBudgetUpdate struct {
	ProjectID           string
	ActorID             int64
	MayManageAnyProject bool
	Budget              domain.EvoBudgetConfig
}

// EvolutionBudgetWriter checks the current project owner and roster in the
// budget transaction. It preserves other settings and rejects archived projects.
type EvolutionBudgetWriter interface {
	UpdateEvolutionBudget(ctx context.Context, req EvolutionBudgetUpdate) error
}

type SOPDetectionProject struct {
	ID     string
	Config domain.SOPDetectionConfig
}

type SOPDetectionUpdate struct {
	ProjectID           string
	ActorID             int64
	MayManageAnyProject bool
	AllowOpenProject    bool
	Config              domain.SOPDetectionConfig
}

type SOPDetectionSettings interface {
	// ReadSOPDetection returns found for a live project, even with no setting.
	ReadSOPDetection(projectID string) (config domain.SOPDetectionConfig, found bool, err error)
	SOPDetectionProjects() ([]SOPDetectionProject, error)
	// UpdateSOPDetection rechecks write authority and preserves the active
	// window when changing models, and the last model when disabling.
	UpdateSOPDetection(ctx context.Context, req SOPDetectionUpdate) (domain.SOPDetectionConfig, error)
}
