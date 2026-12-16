// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"testing"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

func TestBusinessDeliveryAttributionSQLParity(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	now := time.Date(2026, 10, 18, 10, 0, 0, 0, time.UTC)
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"p"}, From: now.Add(-24 * time.Hour), To: now}
	const project = "github:team/repo"
	url := domain.GongfengMRURL(project, 8)
	a := domain.Issue{ID: "a", ProjectID: "p", TapdID: "same"}
	b := domain.Issue{ID: "b", ProjectID: "p", TapdID: "same", AssigneeUserID: 99}
	b.SetDeliveryMRs([]domain.DeliveryMR{{Project: project, IID: 8, URL: url}})
	if err := s.EnsureMRDeliveryState(project, 8, url, b.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeliveryRepo.recordMRState(project, 8, "merged", "main", now.Add(-30*24*time.Hour), now); err != nil {
		t.Fatal(err)
	}
	attempt := func(id, issueID, parent string, hour int, actor int64) domain.Run {
		at := now.Add(-time.Duration(hour) * time.Hour)
		return domain.Run{ID: id, WorkflowID: "wf", CreatedAt: at, UpdatedAt: now.Add(50 * time.Hour), Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: "p", IssueID: issueID, ParentRunID: parent, ResponsibleUserID: actor}, Nodes: map[string]*domain.NodeRun{"n": {NodeID: "n", Status: "succeeded", StartedAt: at, FinishedAt: at.Add(time.Minute)}}}
	}
	runs := []domain.Run{attempt("child", "b", "new", 1, 12), attempt("new", "b", "", 2, 7), attempt("old", "a", "", 4, 5)}
	rows := s.DeliveryRepo.buildDeliveries(filter, now, runs, nil, map[string]domain.Issue{"a": a, "b": b})
	got := analyticsreport.VerifiedDeliveries(filter, []domain.Issue{a, b}, runs, map[string]analyticsreport.DeliveryConfirmation{"b": {RunID: "new"}})
	if len(rows) != 1 || len(got.Rows) != 1 || !rows[0].Delivered {
		t.Fatalf("SQL %+v native %+v", rows, got)
	}
	sql, native := rows[0], got.Rows[0]
	if sql.IssueID != native.IssueID || sql.RunID != native.RunID || sql.UserID != native.UserID || !sql.LastRunAt.Equal(native.LastRunAt) || sql.Delivered != native.Delivered || native.UserID != "7" || !native.LastRunAt.Equal(now.Add(-59*time.Minute)) {
		t.Fatalf("SQL %+v native %+v", sql, native)
	}

	chat := attempt("chat", "b", "", 1, 22)
	chat.Kind, chat.Status, chat.Nodes, chat.UpdatedAt = domain.RunKindWorkspace, "running", nil, now
	earlier := chat
	earlier.ID, earlier.CreatedAt, earlier.UpdatedAt = "previous", filter.From, now.Add(-time.Hour)
	for _, direct := range []bool{true, false} {
		attempts := []domain.Run{chat, earlier}
		proof := analyticsreport.DeliveryConfirmation{Direct: true}
		if !direct {
			attempts = append(attempts, runs...)
			proof = analyticsreport.DeliveryConfirmation{RunID: "new"}
		}
		sqlRows := s.DeliveryRepo.buildDeliveries(filter, now, attempts, nil, map[string]domain.Issue{"a": a, "b": b})
		verified := analyticsreport.VerifiedDeliveries(filter, []domain.Issue{a, b}, attempts, map[string]analyticsreport.DeliveryConfirmation{"b": proof})
		if len(sqlRows) != 1 || len(verified.Rows) != 1 {
			t.Fatalf("direct=%t SQL %+v native %+v", direct, sqlRows, verified)
		}
		want, actual := sqlRows[0], verified.Rows[0]
		if !want.Delivered || !actual.Delivered || actual.DirectDelivery != direct || want.DirectDelivery != actual.DirectDelivery || want.SOPSucceeded != actual.SOPSucceeded || want.RunID != actual.RunID || want.UserID != actual.UserID || !want.LastRunAt.Equal(actual.LastRunAt) || !actual.LastRunAt.Equal(now) {
			t.Fatalf("direct=%t SQL %+v native %+v", direct, want, actual)
		}
	}
}
