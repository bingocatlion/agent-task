// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
)

const (
	runnerNoticeRecipient = "runner-review-fixture-recipient"
	runnerNoticeMessageID = "controlled-runner-review-query-key"
)

type runnerReviewChannel struct {
	messages []botinteraction.OutboundMessage
}

func (*runnerReviewChannel) Kind() string { return domain.BotChannelDingTalk }

func (*runnerReviewChannel) Verify(context.Context, domain.NotificationBot, botinteraction.Credential) (botinteraction.Verification, error) {
	return botinteraction.Verification{}, errors.New("the review notice fixture only supports push")
}

func (*runnerReviewChannel) Connect(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.InboundSink) (botinteraction.Conn, error) {
	return nil, errors.New("the review notice fixture only supports push")
}

func (c *runnerReviewChannel) Push(_ context.Context, _ domain.NotificationBot, _ botinteraction.Credential, message botinteraction.OutboundMessage) botinteraction.SendResult {
	c.messages = append(c.messages, message)
	return botinteraction.SendResult{Outcome: botinteraction.Delivered, PlatformMessageID: runnerNoticeMessageID}
}

func configureRunnerReviewBot(t *testing.T, store *repo.Store, project string, ownerID int64) domain.NotificationBot {
	t.Helper()
	bot, err := store.SaveNotificationBotChecked(domain.NotificationBot{ID: "runner-review-bot", ProjectID: project, OwnerID: ownerID,
		Name: "Runner review fixture", BotID: "runner-fixture-app", Enabled: true, Channel: domain.BotChannelDingTalk,
		TenantExpected: "runner-fixture-corp", TenantExpectedBy: ownerID}, "runner-fixture-secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordBotTenantCandidate(bot.ID, bot.TenantExpected, "fixture-event", bot.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	bot, err = store.NotificationBot(bot.ID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	challenge, err := store.NewBotBindingChallenge(bot, runnerNoticeRecipient, now, true)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := store.ClaimBotBindingChallenge(challenge, ownerID, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ConfirmBotUserBinding(bot, runnerNoticeRecipient, proof, now); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkBotPushTargetVerified(bot, runnerNoticeRecipient, ownerID, now); err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: runnerNoticeRecipient, Name: "Fixture recipient", Type: "single", VerifiedAt: &now}
	bot.SecretConfigured = true
	if err := store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	return bot
}

func verifyRunnerReviewNotice(t *testing.T, ctx context.Context, store *repo.Store, runHub func(string, ...string) []byte,
	ownerID int64, project, hubURL, platformURL, auditorToken string, cursor int64, taskID, runID, marker string) func() {
	t.Helper()
	bot := configureRunnerReviewBot(t, store, project, ownerID)
	base := []string{"notification-relay", "-url", hubURL, "-platform-url", platformURL, "-source", "runner-review-fixture",
		"-project", "demo", "-platform-project", project, "-bot", bot.ID}
	relay := func() {
		runHub(auditorToken, append(base, "-state", filepath.Join(t.TempDir(), "relay.json"), "-after", "0", "-watch", "0")...)
	}
	readReceipt := func() []byte {
		return runHub(auditorToken, append(base, "-receipt-cursor", strconv.FormatInt(cursor, 10), "-verify-provider-receipt")...)
	}
	readDelivery := func(status string) domain.NotificationDelivery {
		t.Helper()
		rows, err := store.NotificationDeliveries(project)
		if err != nil || len(rows) != 1 || rows[0].Status != status || rows[0].EventType != "hub_review_requested" {
			t.Fatalf("expected one %s review delivery, got %d rows (%v)", status, len(rows), err)
		}
		return rows[0]
	}

	relay()
	queued := readDelivery("pending")
	service := notification.New(store)
	channel := &runnerReviewChannel{}
	service.Interactions.RegisterChannel(channel)
	if processed, err := service.ProcessOne(ctx); !processed || err != nil {
		t.Fatalf("notification worker did not process the Runner event: %v (%v)", processed, err)
	}
	if len(channel.messages) != 1 {
		t.Fatalf("expected one controlled DingTalk push, got %d", len(channel.messages))
	}
	message := channel.messages[0]
	if message.ChatID != runnerNoticeRecipient || message.SendKey == "" || !strings.Contains(message.Text, "1 项任务待审核") {
		t.Fatal("delivery lost the intended recipient, send key or review summary")
	}
	for _, private := range []string{taskID, runID, marker, "runner-fixture-secret"} {
		if strings.Contains(message.Text, private) {
			t.Fatal("notification text includes private Runner data")
		}
	}
	sent := readDelivery("sent")
	if sent.ID != queued.ID || sent.ReceiptSource != "platform" || sent.PlatformMessageID != runnerNoticeMessageID || sent.SentAt == nil || sent.DeliveryGeneration <= 0 {
		t.Fatal("notification worker did not persist a provider receipt on the original outbox row")
	}
	var verified struct {
		Cursor  int64  `json:"cursor"`
		TaskID  string `json:"task_id"`
		Kind    string `json:"hub_event_kind"`
		Status  string `json:"hub_event_status"`
		Receipt struct {
			ID                 string `json:"id"`
			MessageID          string `json:"platformMessageId"`
			DeliveryGeneration int    `json:"deliveryGeneration"`
		} `json:"receipt"`
	}
	proof := readReceipt()
	if err := json.Unmarshal(proof, &verified); err != nil || verified.Cursor != cursor || verified.TaskID != taskID ||
		verified.Kind != "task_handoff" || verified.Status != "review" || verified.Receipt.ID != sent.ID ||
		verified.Receipt.MessageID != runnerNoticeMessageID || verified.Receipt.DeliveryGeneration != sent.DeliveryGeneration {
		t.Fatalf("provider receipt could not be attributed to the original Runner review event: %v", err)
	}

	return func() {
		t.Helper()
		relay() // A fresh checkpoint replays the original event after approval and writeback.
		after := readDelivery("sent")
		if processed, err := service.ProcessOne(ctx); processed || err != nil || len(channel.messages) != 1 ||
			after.ID != sent.ID || after.DeliveryGeneration != sent.DeliveryGeneration || !bytes.Equal(readReceipt(), proof) {
			t.Fatalf("notification replay changed the original delivery or issued another push: %v (%v)", processed, err)
		}
		t.Log("one controlled DingTalk push matched the original Runner review event; replay after approval and checklist writeback preserved the provider receipt")
	}
}
