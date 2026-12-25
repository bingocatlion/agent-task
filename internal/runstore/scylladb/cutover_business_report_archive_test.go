// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestCutoverBusinessReportKeepsOneVerifiedMerge(t *testing.T) {
	const projectID = "report-cutover"
	const repositoryID = "original-repository"
	const providerProject = "gitlab:reviews.example.test/team/code"
	key := domain.MRDeliveryKey{Project: providerProject, IID: 7}
	merged := time.Date(2026, 10, 3, 9, 1, 2, 0, time.UTC)
	history := executionstorage.MySQLMongoProjectHistory{
		ProjectID: projectID, IssueRosterVersion: executionstorage.MySQLMongoIssueReportHistoryVersion,
		IssueIDs: []string{"issue-1"},
		IssueReports: []executionstorage.MySQLMongoHistoricalIssueReport{
			{ID: "issue-1", ProjectID: projectID, DeliveryState: "merged", DeliveryMRState: "integrated"},
		},
		MR: []executionstorage.MySQLMongoHistoricalMR{{
			ProjectID: projectID, IssueID: "issue-1", MRProject: providerProject, MRIID: 7,
			State: sql.NullString{String: "merged", Valid: true}, TargetBranch: sql.NullString{String: "main", Valid: true},
			MergedAt: sql.NullTime{Time: merged, Valid: true}, CheckedAt: sql.NullTime{Time: merged.Add(time.Second), Valid: true},
			Lineage: &executionstorage.MySQLMongoMRSourceLineage{RepositoryID: repositoryID, Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/code"},
		}},
		MRRepositoryAnchors: []executionstorage.MySQLMongoMRRepositoryAnchor{
			{ProjectID: projectID, RepositoryID: repositoryID, Provider: "gitlab", Host: "reviews.example.test", RemoteRepository: "team/code"},
		},
	}
	archive, err := projectCutoverBusinessHistory(history)
	if err != nil {
		t.Fatal(err)
	}
	old := archive.mrs[key]
	claim := businessNativeIssueRead{
		result:   BusinessNativeIssueEvidence{Issue: domain.Issue{ID: "issue-1", ProjectID: projectID, DeliveryState: "merged"}},
		delivery: businessNativeIssueDelivery{label: "integrated", legacyURL: old.state.MRURL},
	}
	if refs, err := archive.verifyIssueDelivery(claim, nil); err != nil || len(refs) != 1 || refs[0].RepositoryID != repositoryID {
		t.Fatalf("historical ref did not prove its Issue association: %+v %v", refs, err)
	}
	current := old.state
	current.CheckedAt = current.CheckedAt.Add(time.Minute)
	evidence := BusinessReportExecutionEvidence{archivedMRs: archive.mrs,
		TrackerEvidence: []NativeMRTrackerEvidence{{ProjectID: projectID, RepositoryID: repositoryID, State: current}}}
	observations := map[domain.MRDeliveryKey]domain.MRDeliveryState{key: current}
	if err := mergeCutoverBusinessMRs(observations, evidence); err != nil || len(observations) != 1 || observations[key] != current {
		t.Fatalf("same-repository overlap produced extra or changed merges: %+v %v", observations, err)
	}
	evidence.TrackerEvidence[0].RepositoryID = "another-repository"
	if err := mergeCutoverBusinessMRs(observations, evidence); !errors.Is(err, errBusinessReportEvidenceUnavailable) {
		t.Fatalf("mixed merge accepted a conflicting repository: %v", err)
	}
	claim.delivery.legacyURL = "https://reviews.example.test/other/code/-/merge_requests/7"
	if _, err := archive.verifyIssueDelivery(claim, nil); !errors.Is(err, errBusinessNativeMRUnlinked) {
		t.Fatalf("archive accepted an Issue reference outside its verified remote: %v", err)
	}
}
