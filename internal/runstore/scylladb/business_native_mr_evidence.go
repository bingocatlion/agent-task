// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

const businessNativeMRMaxProjects = 64

var (
	errBusinessNativeMRUnavailable = apperr.New(apperr.Unavailable, "原生需求的 MR 交付证据不完整").
					With("code", "business_report_native_mr_evidence_unavailable")
	errBusinessNativeMRUnsupported = errors.New("unsupported native MR workflow, output or checkout")
	errBusinessNativeMRImported    = errors.New("project has an independent historical execution publication")
	errBusinessNativeMRUnlinked    = errors.New("Issue contains delivery evidence without an exact native MR receipt")
)

// BusinessNativeMREvidence covers original native Issue attempts in the
// authorized selection. It cannot admit a report that also counts unlinked
// executions, independently registered MRs, or imported historical evidence.
type BusinessNativeMREvidence struct {
	Scope    BusinessReportScope
	Delivery analyticsreport.DeliveryEvidence
}

type BusinessNativeMREvidenceRepo struct {
	projects     *BusinessNativeProjectEvidenceRepo
	observations *NativeMRObservationsRepo
}

func NewBusinessNativeMREvidenceRepo(observations *NativeMRObservationsRepo) (*BusinessNativeMREvidenceRepo, error) {
	if observations == nil || observations.native == nil || !observations.native.issues.NativeMRDiscoveryAvailable() ||
		observations.native.runs.mySQLRunPublications == "" {
		return nil, errBusinessNativeMRUnavailable
	}
	projects, err := NewBusinessNativeProjectEvidenceRepo(observations.native)
	if err != nil {
		return nil, errors.Join(errBusinessNativeMRUnavailable, err)
	}
	return &BusinessNativeMREvidenceRepo{projects: projects, observations: observations}, nil
}

type businessNativeMRProjectRead struct {
	id       string
	project  businessNativeProjectRead
	receipts []nativeMRReceiptRead
	archived bool
}

// ReadBusinessNativeMREvidence accepts a single project or every project in
// the selected business scope when projectID is empty. All captures precede
// all rechecks, giving the Issue, Run and provider witnesses a common interval.
func (r *BusinessNativeMREvidenceRepo) ReadBusinessNativeMREvidence(ctx context.Context, selection string,
	actor projectstore.BusinessReportActor, projectID string,
) (BusinessNativeMREvidence, error) {
	var zero BusinessNativeMREvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if projectID != "" && !validProjectID(projectID) {
		return zero, apperr.New(apperr.Invalid, "项目标识无效")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scopes := r.projects.catalog.scopes
	before, err := scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	scope := before.scope
	if projectID != "" {
		index := slices.IndexFunc(scope.Projects, func(project domain.Project) bool { return project.ID == projectID })
		if index < 0 {
			return zero, errBusinessReportDenied
		}
		project := scope.Projects[index]
		scope.Projects = []domain.Project{project}
		scope.Domains = slices.DeleteFunc(slices.Clone(scope.Domains), func(d domain.BusinessDomain) bool { return d.ID != project.BusinessDomainID })
	}
	if len(scope.Projects) > businessNativeMRMaxProjects {
		return zero, errors.Join(errBusinessNativeMRUnavailable, errBusinessNativeProjectLimit)
	}
	result := BusinessNativeMREvidence{Scope: scope, Delivery: analyticsreport.DeliveryEvidence{
		Issues: []domain.Issue{}, Runs: []domain.Run{}, States: []domain.MRDeliveryState{},
		Events: make(map[string][]domain.RunEvent), Refs: make(map[string][]domain.DeliveryMR),
	}}
	budget := businessNativeProjectBudget{attempts: businessNativeProjectMaxAttempts}
	seen := make(map[domain.MRDeliveryKey]struct{})
	reads := make([]businessNativeMRProjectRead, 0, len(scope.Projects))
	for _, project := range scope.Projects {
		read, err := r.readProject(ctx, project.ID, &budget, &result.Delivery, seen)
		if err != nil {
			return zero, errors.Join(errBusinessNativeMRUnavailable, err)
		}
		reads = append(reads, read)
	}
	if err := r.revalidateProjects(ctx, reads); err != nil {
		return zero, errors.Join(errBusinessNativeMRUnavailable, err)
	}
	if err := scopes.revalidateBusinessReportScope(ctx, selection, actor, before); err != nil {
		return zero, err
	}
	return result, nil
}

func (r *BusinessNativeMREvidenceRepo) readProject(ctx context.Context, projectID string, budget *businessNativeProjectBudget,
	delivery *analyticsreport.DeliveryEvidence, seen map[domain.MRDeliveryKey]struct{},
) (businessNativeMRProjectRead, error) {
	return r.readProjectWithArchive(ctx, projectID, budget, delivery, seen, nil)
}

func (r *BusinessNativeMREvidenceRepo) readProjectWithArchive(ctx context.Context, projectID string, budget *businessNativeProjectBudget,
	delivery *analyticsreport.DeliveryEvidence, seen map[domain.MRDeliveryKey]struct{}, archive *cutoverBusinessReportArchive,
) (businessNativeMRProjectRead, error) {
	var zero businessNativeMRProjectRead
	var archivedIssues map[string]*executionstorage.MySQLMongoHistoricalIssueReport
	if archive == nil {
		if err := r.requireNativeProject(ctx, projectID); err != nil {
			return zero, err
		}
	} else {
		archivedIssues = archive.issues
	}
	project, err := r.projects.readScopedProjectWithBudget(ctx, projectID, budget, archivedIssues)
	if err != nil {
		return zero, err
	}
	// Deleted and moved Issues can retain original provider history even
	// when current Issue reads would exclude them from the project.
	if len(project.heads) != len(project.reads) {
		return zero, errBusinessNativeMRUnavailable
	}
	for id := range archivedIssues {
		if head, ok := project.heads[id]; !ok || head.project != projectID || head.deletion != "" {
			return zero, errBusinessNativeMRUnavailable
		}
	}
	read := businessNativeMRProjectRead{id: projectID, project: project, archived: archive != nil}
	for _, issue := range project.reads {
		if err := r.addIssue(ctx, issue, &read, delivery, seen, archive); err != nil {
			return zero, err
		}
	}
	return read, nil
}

func (r *BusinessNativeMREvidenceRepo) addIssue(ctx context.Context, issue businessNativeIssueRead, read *businessNativeMRProjectRead,
	delivery *analyticsreport.DeliveryEvidence, seen map[domain.MRDeliveryKey]struct{}, archive *cutoverBusinessReportArchive,
) error {
	refs := make([]domain.DeliveryMR, 0, len(issue.attempts))
	for _, attempt := range issue.attempts {
		run := attempt.attempt.Run
		receipt, required, err := r.readAttempt(ctx, issue.head, attempt)
		if err != nil {
			return err
		}
		delivery.Runs = append(delivery.Runs, run)
		delivery.Events[run.ID] = run.Events
		if !required {
			continue
		}
		state := receipt.deliveryState()
		if !currentBusinessNativeMRState(state, time.Now().UTC()) {
			return nativeMRProofFailure("receipt_stale", nil)
		}
		key := domain.MRDeliveryKey{Project: state.MRProject, IID: state.MRIID}
		if _, duplicate := seen[key]; duplicate {
			return errBusinessNativeMRUnavailable
		}
		seen[key] = struct{}{}
		ref := domain.DeliveryMR{RepositoryID: receipt.read.binding.Origin.Repository, Project: key.Project,
			IID: key.IID, URL: state.MRURL, State: state.State, TargetBranch: state.TargetBranch}
		refs = append(refs, ref)
		delivery.Refs[run.ID] = []domain.DeliveryMR{ref}
		delivery.States = append(delivery.States, state)
		read.receipts = append(read.receipts, receipt)
	}
	item := issue.result.Issue
	if archive != nil && archive.issues[item.ID] != nil {
		var err error
		refs, err = archive.verifyIssueDelivery(issue, refs)
		if err != nil {
			return err
		}
	} else if !verifiedBusinessNativeIssueDelivery(issue.delivery, item.DeliveryState, refs) {
		return errBusinessNativeMRUnlinked
	}
	item.SetDeliveryMRs(refs)
	delivery.Issues = append(delivery.Issues, item)
	return nil
}

func (r *BusinessNativeMREvidenceRepo) readAttempt(ctx context.Context, issue scyllaIssueRecord,
	attempt businessNativeAttemptRead,
) (nativeMRReceiptRead, bool, error) {
	var zero nativeMRReceiptRead
	run := attempt.attempt.Run
	command, err := r.projects.native.runs.readCommand(ctx, attempt.address)
	if err != nil || command.version != attempt.attempt.RunVersion || command.operation != attempt.operation {
		return zero, false, errors.Join(errBusinessNativeMRUnavailable, err)
	}
	if len(attempt.proofs) == 0 && businessNativeRunNeverExecuted(command) {
		return zero, false, nil
	}
	required, err := businessNativeMRRequired(command.run)
	if err != nil || !required {
		return zero, false, err
	}
	// The Issue link contains a hash of the original request key. Recover
	// that key from the exact Run's candidate, then independently verify
	// the Issue publication and the provider binding from the original key.
	candidate, err := r.projects.native.issues.nativeMRCandidates.lookup(ctx, run.ID)
	if err != nil || candidate.IssueID != issue.id || candidate.ProjectID != issue.project {
		return zero, false, errors.Join(errBusinessNativeMRUnavailable, err)
	}
	receipt, err := r.observations.readNativeMRReceipt(ctx, candidate)
	if err != nil {
		return zero, false, err
	}
	binding := receipt.read.binding
	provider := binding.Origin.ProviderProject
	_, _, _, external := domain.ExternalMRProject(provider)
	if binding.RunVersion != command.version || binding.RunOperation != command.operation ||
		binding.IssueRevision != issue.revision || binding.IssueOperation != issue.operation ||
		receipt.read.attempt.settled != attempt.settled ||
		!external && !strings.HasPrefix(provider, "github:") {
		return zero, false, errBusinessNativeMRUnavailable
	}
	return receipt, true, nil
}

func businessNativeMRRequired(run domain.Run) (bool, error) {
	var err error
	if isNativeChain(run) {
		_, _, err = nativeChain(run)
	} else {
		_, _, err = fixedNativeWorkflowNodes(run)
	}
	if err != nil || run.ArtifactCount > len(run.Artifacts) || len(run.RepositoryContexts()) > 1 {
		return false, errors.Join(errBusinessNativeMRUnsupported, err)
	}
	var contracts, artifacts int
	var contractPath string
	for _, node := range run.WorkflowSnapshot.Nodes {
		before := contracts
		for _, output := range node.ArtifactOutputs {
			if domain.MRArtifactPriority(output.Name, output.Path, node.ID) <= 0 {
				continue
			}
			if node.ID != "mr" || output.Name != "mr-body" {
				return false, errBusinessNativeMRUnsupported
			}
			contracts++
			contractPath = output.Path
		}
		if node.ID == "mr" && before == contracts {
			return false, errBusinessNativeMRUnsupported
		}
	}
	for _, artifact := range run.Artifacts {
		if domain.MRArtifactPriority(artifact.Name, artifact.Path, artifact.NodeID) <= 0 {
			continue
		}
		if artifact.NodeID != "mr" || artifact.Name != "mr-body" || artifact.Path != contractPath {
			return false, errBusinessNativeMRUnsupported
		}
		artifacts++
	}
	if contracts == 0 && artifacts == 0 && len(run.RepositoryContexts()) == 0 {
		return false, nil
	}
	if contracts != 1 || artifacts != 1 || run.Status != "succeeded" {
		return false, errBusinessNativeMRUnsupported
	}
	return true, nil
}

func currentBusinessNativeMRState(state domain.MRDeliveryState, at time.Time) bool {
	return state.State == "merged" || state.State == "closed" || !state.CheckedAt.Before(at.Add(-NativeMRObservationRefreshAge))
}

func verifiedBusinessNativeIssueDelivery(issue businessNativeIssueDelivery, deliveryLabel string, refs []domain.DeliveryMR) bool {
	deliveryLabel = strings.ToLower(strings.TrimSpace(deliveryLabel))
	issue.label = strings.ToLower(strings.TrimSpace(issue.label))
	if len(refs) == 0 {
		return len(issue.refs) == 0 && issue.legacyURL == "" && issue.label == "" && deliveryLabel == ""
	}
	if len(issue.refs) > len(refs) || issue.label == "integrated" {
		return false
	}
	for _, saved := range issue.refs {
		if strings.EqualFold(strings.TrimSpace(saved.State), "integrated") || !slices.ContainsFunc(refs, func(ref domain.DeliveryMR) bool {
			return ref.URL == saved.URL && (saved.RepositoryID == "" || ref.RepositoryID == saved.RepositoryID) &&
				(saved.Project == "" || ref.Project == saved.Project) && (saved.IID == 0 || ref.IID == saved.IID) &&
				(saved.TargetBranch == "" || ref.TargetBranch == saved.TargetBranch)
		}) {
			return false
		}
	}
	if issue.legacyURL != "" && !slices.ContainsFunc(refs, func(ref domain.DeliveryMR) bool { return ref.URL == issue.legacyURL }) {
		return false
	}
	if deliveryLabel == "merged" || issue.label == "merged" {
		return domain.AggregateDeliveryMRState(refs) == "merged"
	}
	return true
}

func (r *BusinessNativeMREvidenceRepo) requireNativeProject(ctx context.Context, projectID string) error {
	var imported string
	runs := r.projects.native.runs
	query := "SELECT project_id FROM " + runs.mySQLRunPublications + " WHERE project_id=?"
	err := runs.query(ctx, query, projectID).Consistency(gocql.LocalSerial).Scan(&imported)
	if err == nil {
		return errBusinessNativeMRImported
	}
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	return err
}

func (r *BusinessNativeMREvidenceRepo) revalidateProjects(ctx context.Context, reads []businessNativeMRProjectRead) error {
	for _, read := range reads {
		for _, receipt := range read.receipts {
			if err := r.projects.native.issues.nativeMRCandidates.require(ctx, receipt.read.binding.Origin.Run); err != nil {
				return err
			}
			if err := r.observations.revalidateNativeMRReceipt(ctx, receipt); err != nil {
				return err
			}
			if !currentBusinessNativeMRState(receipt.deliveryState(), time.Now().UTC()) {
				return nativeMRProofFailure("receipt_stale", nil)
			}
		}
		if err := r.projects.revalidateScopedProject(ctx, read.id, read.project); err != nil {
			return err
		}
		if !read.archived {
			if err := r.requireNativeProject(ctx, read.id); err != nil {
				return err
			}
		}
	}
	return nil
}
