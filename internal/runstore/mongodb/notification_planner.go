// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// projectRunNotifications runs under the run write's existing transaction.
// Only the appended event positions participate, including after migration.
func (r *RunsRepo) projectRunNotifications(ctx context.Context, snapshot runSnapshot, run domain.Run, end int) error {
	if !validFixedBucket(snapshot.AdmissionBucket) || run.ExecutionContext.IsEvolutionReplay() || end <= snapshot.EventCount {
		return nil
	}
	bindings := domain.WorkflowNotifications(run.WorkflowSnapshot)
	if len(bindings) == 0 {
		return nil
	}
	store := NotificationsRepo{db: r.db}
	for i := snapshot.EventCount; i < end; i++ {
		event := run.Events[i]
		binding, node, trigger, ok := fixedNotificationBinding(run, event, bindings[0])
		if !ok {
			continue
		}
		if err := store.enqueueExecutionDelivery(ctx, run, event, binding, node, trigger, i, snapshot.LeaseState.LeaseReadAt); err != nil {
			return err
		}
	}
	return nil
}

func fixedNotificationBinding(run domain.Run, event domain.RunEvent, binding domain.NotificationBinding) (domain.NotificationBinding, domain.WorkflowNode, string, bool) {
	var node domain.WorkflowNode
	if event.NodeID == "" {
		switch event.Type {
		case "run.succeeded":
			return binding, node, "succeeded", slices.Contains(binding.Events, "succeeded")
		case "run.failed":
			// A setup/runtime failure without a node failure still gets a
			// reminder. The node's own failure otherwise already explains it.
			if slices.ContainsFunc(run.Events, func(ev domain.RunEvent) bool {
				return ev.NodeID != "" && executionNodeNotificationTrigger(ev.Type) == "failed"
			}) {
				return binding, node, "", false
			}
			binding = domain.NodeReminderBindings([]domain.NotificationBinding{binding})[0]
			binding.Scope = "run"
			return binding, node, "failed", true
		}
		return binding, node, "", false
	}
	trigger := executionNodeNotificationTrigger(event.Type)
	if trigger == "" {
		return binding, node, "", false
	}
	for _, candidate := range run.WorkflowSnapshot.Nodes {
		if candidate.ID == event.NodeID {
			return domain.NodeReminderBindings([]domain.NotificationBinding{binding})[0], candidate, trigger, true
		}
	}
	return binding, node, "", false
}

func executionNodeNotificationTrigger(eventType string) string {
	switch eventType {
	case "node.failed", "agent.turns.declined":
		return "failed"
	case "approval.waiting", "gate.waiting", "agent.turns.exhausted", "agent.loop.exhausted", "node.paused":
		return "waiting"
	default:
		return ""
	}
}

func (r *NotificationsRepo) enqueueExecutionDelivery(ctx context.Context, run domain.Run, event domain.RunEvent,
	binding domain.NotificationBinding, node domain.WorkflowNode, trigger string, seq int, now time.Time,
) error {
	projectID := run.ExecutionContext.ProjectID
	doc, err := r.readBot(ctx, binding.BotID, false)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (doc.ProjectID != projectID || doc.Deleted) {
		return nil
	}
	if err != nil {
		return err
	}
	bot, err := doc.bot()
	if err != nil || !bot.Enabled || bot.Target == nil || bot.ChannelKind() == domain.BotChannelWeCom {
		return err
	}
	var project projectDoc
	projectProjection := bson.D{{Key: "name", Value: 1}, {Key: "owner_user_id", Value: 1}, {Key: "members", Value: 1}, {Key: "archived_at_ns", Value: 1}}
	err = r.db.Collection(projectEntries).FindOne(ctx, idFilter(projectID), options.FindOne().SetProjection(projectProjection)).Decode(&project)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && project.ArchivedAtNS != nil {
		return nil
	}
	if err != nil {
		return err
	}
	item := domain.NotificationDelivery{ID: executionNotificationID(fmt.Sprintf("run:%s:%d:%s", run.ID, seq, binding.BotID)),
		ProjectID: projectID, BotID: bot.ID, RunID: run.ID, SourceType: "run", SourceID: run.ID, NodeID: node.ID, EventType: trigger,
		TargetID: bot.Target.ID, TargetType: "single", WaitingPolicy: binding.WaitingPolicy}
	if item.WaitingPolicy == "" {
		item.WaitingPolicy = "actionable"
	}
	renderContext, err := r.executionNotificationContext(ctx, run, event, node, trigger, project.Name, &item)
	if err != nil {
		return err
	}
	body, source, renderErr := domain.RenderNotification(binding, renderContext)
	item.Content, item.ContentSource = body, source
	target, err := r.notificationTargetSnapshot(ctx, bot, bot.Target.ID)
	if err != nil && !errors.Is(err, notificationstore.ErrTargetUnverified) {
		return err
	}
	// Configuration stores only the selected ID. Name and verification are
	// projected from the authoritative recipient binding.
	item.TargetName = target.Name
	delivery := notificationDeliveryDoc{ID: item.ID, ProjectID: projectID, Message: item, CreatedAt: now, NextAttemptAt: now, Generation: 1,
		State: notificationstore.DeliveryPending, Tenant: bot.TenantKey, CredentialVersion: bot.CredentialVersion,
		BindingRevision: target.BindingRevision, RecipientUserID: target.UserID}
	switch {
	case renderErr != nil:
		delivery.State, delivery.Detail, delivery.Message.ContentSource = notificationstore.DeliveryFailed, "通知模板无法渲染", "invalid"
	case !bot.SecretConfigured || err != nil || !project.membership().HasMember(target.UserID):
		delivery.State, delivery.Detail = notificationstore.DeliveryTargetUnavailable, "接收人当前未验证或没有项目访问权限"
	}
	// An exact idempotent event projection never edits its frozen recipient
	// or lifecycle state. The run and this insert commit or roll back together.
	_, err = r.db.Collection(notificationDeliveries).UpdateOne(ctx, idFilter(item.ID),
		bson.D{{Key: "$setOnInsert", Value: delivery}}, options.UpdateOne().SetUpsert(true))
	return err
}

func (r *NotificationsRepo) executionNotificationContext(ctx context.Context, run domain.Run, event domain.RunEvent,
	node domain.WorkflowNode, trigger, projectName string, item *domain.NotificationDelivery,
) (domain.NotificationContext, error) {
	scope, result := "节点", ""
	item.SourceName = node.Name
	if node.ID == "" {
		scope, node.Name, item.SourceName = "LOOP", "全部节点", run.WorkflowSnapshot.Name
		result = domain.BuildWorkflowNotificationResult(run)
	}
	status := "需要人工处理"
	switch trigger {
	case "succeeded":
		status = scope + "已完成"
	case "failed":
		status = scope + "失败"
	}
	values := map[string]string{"project": projectName, "workflow": run.WorkflowSnapshot.Name, "node": node.Name,
		"input": run.Input, "status": status, "issue.title": "未关联需求", "error": event.Message}
	if nr := run.Nodes[node.ID]; nr != nil {
		result, item.Attempt, item.ReworkCount = nr.Output, nr.Attempt, nr.ReworkCount
		if nr.Error != "" {
			values["error"] = nr.Error
		}
	}
	if issueID := run.ExecutionContext.IssueID; issueID != "" {
		var issue issueDoc
		filter := bson.D{{Key: "_id", Value: issueID}, {Key: "project_id", Value: item.ProjectID}}
		err := r.db.Collection(issueEntries).FindOne(ctx, filter).Decode(&issue)
		if err == nil {
			current, err := issue.issue()
			if err != nil {
				return domain.NotificationContext{}, err
			}
			values["issue.title"], values["issue.id"] = current.Title, current.ID
		} else if !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.NotificationContext{}, err
		}
	}
	return domain.NotificationContext{Values: values, Result: result, SourceType: "run",
		Fallback: item.SourceName + "：" + status + "。请在平台查看详情。"}, nil
}

func executionNotificationID(value string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(value)))
}
