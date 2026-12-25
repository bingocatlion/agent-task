// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

type cutoverBusinessReportArchive struct {
	issues map[string]*executionstorage.MySQLMongoHistoricalIssueReport
	mrs    map[domain.MRDeliveryKey]cutoverBusinessMR
	refs   map[string][]domain.DeliveryMR
	runs   []cutoverReportOriginalRun
}

type cutoverBusinessMR struct {
	projectID    string
	repositoryID string
	state        domain.MRDeliveryState
}

func (r *cutoverReportRunAuthority) readBusinessArchive(ctx context.Context, projectID string) (*cutoverBusinessReportArchive, error) {
	archive, err := r.readProjectArchive(ctx, projectID)
	if err != nil || archive.history.ProjectID == "" {
		return nil, err
	}
	result, err := projectCutoverBusinessHistory(archive.history)
	if err != nil {
		return nil, err
	}
	result.runs, err = r.readArchivedRoots(ctx, projectID, archive)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func projectCutoverBusinessHistory(history executionstorage.MySQLMongoProjectHistory) (*cutoverBusinessReportArchive, error) {
	if history.ProjectID == "" || history.IssueRosterVersion != executionstorage.MySQLMongoIssueReportHistoryVersion ||
		history.IssueReports == nil || len(history.IssueIDs) != len(history.IssueReports) {
		return nil, errBusinessReportEvidenceUnavailable
	}
	result := &cutoverBusinessReportArchive{
		issues: make(map[string]*executionstorage.MySQLMongoHistoricalIssueReport, len(history.IssueReports)),
		mrs:    make(map[domain.MRDeliveryKey]cutoverBusinessMR, len(history.MR)),
		refs:   make(map[string][]domain.DeliveryMR),
	}
	for i := range history.IssueReports {
		issue := &history.IssueReports[i]
		if issue.ID != history.IssueIDs[i] || issue.ProjectID != history.ProjectID || issue.UnresolvedMRReferences || result.issues[issue.ID] != nil {
			return nil, errBusinessReportEvidenceUnavailable
		}
		result.issues[issue.ID] = issue
	}
	anchors := make(map[string]executionstorage.MySQLMongoMRRepositoryAnchor, len(history.MRRepositoryAnchors))
	for _, anchor := range history.MRRepositoryAnchors {
		anchors[anchor.RepositoryID] = anchor
	}
	for _, mr := range history.MR {
		key := domain.MRDeliveryKey{Project: mr.MRProject, IID: int(mr.MRIID)}
		if mr.ProjectID != history.ProjectID || result.issues[mr.IssueID] == nil || key.IID <= 0 || int64(key.IID) != mr.MRIID {
			return nil, errBusinessReportEvidenceUnavailable
		}
		if _, duplicate := result.mrs[key]; duplicate {
			return nil, errBusinessReportEvidenceUnavailable
		}
		url := domain.GongfengMRURL(key.Project, key.IID)
		p, iid, canonical, ok := domain.ParseDeliveryMRURL(url)
		if !ok || p != key.Project || iid != key.IID || canonical != url {
			return nil, errBusinessReportEvidenceUnavailable
		}
		var repoID string
		if link := mr.Lineage; link != nil && link.RepositoryID != "" {
			anchor, ok := anchors[link.RepositoryID]
			if !ok || anchor.ProjectID != history.ProjectID || anchor.Provider != link.Provider ||
				anchor.Host != link.Host || anchor.RemoteRepository != link.RemoteRepository {
				return nil, errBusinessReportEvidenceUnavailable
			}
			repoID = anchor.RepositoryID
		}
		state := domain.MRDeliveryState{IssueID: mr.IssueID, MRProject: key.Project, MRIID: key.IID, MRURL: url,
			State: mr.State.String, TargetBranch: mr.TargetBranch.String, MergedAt: mr.MergedAt.Time, CheckedAt: mr.CheckedAt.Time}
		result.mrs[key] = cutoverBusinessMR{projectID: history.ProjectID, repositoryID: repoID, state: state}
		result.refs[mr.IssueID] = append(result.refs[mr.IssueID], domain.DeliveryMR{
			RepositoryID: repoID, Project: key.Project, IID: key.IID, URL: url, State: state.State, TargetBranch: state.TargetBranch})
	}
	return result, nil
}

func (a *cutoverBusinessReportArchive) verifyIssueDelivery(issue businessNativeIssueRead, native []domain.DeliveryMR) ([]domain.DeliveryMR, error) {
	current := issue.result.Issue
	original := a.issues[current.ID]
	refs := slices.Clone(native)
	for _, frozen := range a.refs[current.ID] {
		if !slices.ContainsFunc(native, func(ref domain.DeliveryMR) bool { return ref.Project == frozen.Project && ref.IID == frozen.IID }) {
			refs = append(refs, frozen)
		}
	}
	if verifiedBusinessNativeIssueDelivery(issue.delivery, current.DeliveryState, refs) {
		return refs, nil
	}
	// Frozen Issue labels may describe a legacy lifecycle. Keep their exact
	// source value and verify each reference independently of the label.
	if current.DeliveryState != original.DeliveryState || issue.delivery.label != original.DeliveryMRState {
		return nil, errBusinessNativeMRUnlinked
	}
	for _, mr := range original.MRs {
		if proof, ok := a.mrs[domain.MRDeliveryKey{Project: mr.MRProject, IID: mr.MRIID}]; !ok || proof.state.IssueID != current.ID ||
			mr.RepositoryID != "" && proof.repositoryID != mr.RepositoryID {
			return nil, errBusinessNativeMRUnlinked
		}
	}
	for _, saved := range issue.delivery.refs {
		if !slices.ContainsFunc(refs, func(candidate domain.DeliveryMR) bool {
			return (saved.URL == "" || candidate.URL == saved.URL) && (saved.Project == "" || candidate.Project == saved.Project) &&
				(saved.IID == 0 || candidate.IID == saved.IID) && (saved.RepositoryID == "" || candidate.RepositoryID == saved.RepositoryID) &&
				(saved.TargetBranch == "" || candidate.TargetBranch == saved.TargetBranch) &&
				(saved.URL != "" || saved.Project != "" && saved.IID > 0)
		}) {
			return nil, errBusinessNativeMRUnlinked
		}
	}
	if issue.delivery.legacyURL != "" && !slices.ContainsFunc(refs, func(ref domain.DeliveryMR) bool {
		return ref.URL == strings.TrimSpace(issue.delivery.legacyURL)
	}) {
		return nil, errBusinessNativeMRUnlinked
	}
	return refs, nil
}

func mergeCutoverBusinessMRs(native map[domain.MRDeliveryKey]domain.MRDeliveryState, evidence BusinessReportExecutionEvidence) error {
	trackers := make(map[domain.MRDeliveryKey]NativeMRTrackerEvidence, len(evidence.TrackerEvidence))
	for _, proof := range evidence.TrackerEvidence {
		trackers[domain.MRDeliveryKey{Project: proof.State.MRProject, IID: proof.State.MRIID}] = proof
	}
	for key, archived := range evidence.archivedMRs {
		current, overlap := native[key]
		if !overlap {
			native[key] = archived.state
			continue
		}
		proof := trackers[key]
		if archived.repositoryID == "" || archived.repositoryID != proof.RepositoryID || archived.projectID != proof.ProjectID ||
			archived.state.IssueID != current.IssueID || archived.state.MRURL != current.MRURL ||
			archived.state.TargetBranch != "" && archived.state.TargetBranch != current.TargetBranch ||
			archived.state.CheckedAt.After(current.CheckedAt) ||
			archived.state.State == "merged" && (current.State != "merged" || !archived.state.MergedAt.IsZero() && !archived.state.MergedAt.Equal(current.MergedAt)) {
			return errBusinessReportEvidenceUnavailable
		}
	}
	return nil
}
