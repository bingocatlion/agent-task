// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

type executionTrialTestStore struct {
	request notificationstore.ExecutionTrialRequest
	intent  notificationstore.ExecutionTrialIntent
	receipt *notificationstore.ExecutionTrialReceipt
	began   bool
	result  notificationstore.ExecutionSendResult
}

func newExecutionTrialTestStore() *executionTrialTestStore {
	bot := receiverFixtureBot()
	bot.ConfigVersion = 7
	return &executionTrialTestStore{
		request: notificationstore.ExecutionTrialRequest{ProjectID: bot.ProjectID, BotID: bot.ID, TargetID: "fixture-staff",
			RequestID: "fixture-stable-request", ActorID: 41, ExpectedConfigVersion: bot.ConfigVersion},
		intent: notificationstore.ExecutionTrialIntent{ID: "fixture-committed-trial", Bot: bot,
			Target: domain.BotChat{ID: "fixture-staff", Type: "single"}, Secret: "fixture-trial-secret",
			SendKey: "fixture-committed-send-key", Deadline: time.Now().Add(time.Minute)},
	}
}

func (s *executionTrialTestStore) BeginExecutionPushTrial(_ context.Context, request notificationstore.ExecutionTrialRequest) (*notificationstore.ExecutionTrialIntent, *notificationstore.ExecutionTrialReceipt, error) {
	if request != s.request {
		return nil, nil, notificationstore.ErrTrialConflict
	}
	if s.receipt != nil {
		return nil, s.receipt, nil
	}
	if s.began {
		return nil, &notificationstore.ExecutionTrialReceipt{ID: s.intent.ID, Status: notificationstore.DeliverySending}, nil
	}
	s.began = true
	return &s.intent, nil, nil
}

func (s *executionTrialTestStore) FinishExecutionPushTrial(ctx context.Context, got notificationstore.ExecutionTrialIntent, result notificationstore.ExecutionSendResult) (notificationstore.ExecutionTrialReceipt, error) {
	if ctx.Err() != nil || !s.began || got.ID != s.intent.ID || got.SendKey != s.intent.SendKey || s.receipt != nil {
		return notificationstore.ExecutionTrialReceipt{}, errors.New("fixture result did not match committed trial")
	}
	s.result = result
	receipt := notificationstore.ExecutionTrialReceipt{ID: got.ID, Status: result.Status, Detail: result.Detail}
	if result.Status == notificationstore.DeliverySent {
		verifiedAt := time.Now().UTC()
		receipt.Target = &domain.BotChat{ID: got.Target.ID, Type: "single", VerifiedAt: &verifiedAt}
	}
	s.receipt = &receipt
	return receipt, nil
}

func TestExecutionTrialRequiresPositiveReceiptAndReplaysItsRequest(t *testing.T) {
	for _, row := range []struct {
		name    string
		outcome botinteraction.SendResult
		want    string
	}{
		{"confirmed", botinteraction.SendResult{Outcome: botinteraction.Delivered, PlatformMessageID: "provider-message-1"}, notificationstore.DeliverySent},
		{"uncertain", botinteraction.SendResult{Outcome: botinteraction.Unknown, SafeDetail: "fixture-trial-secret"}, notificationstore.DeliveryUnknown},
		{"missing receipt", botinteraction.SendResult{Outcome: botinteraction.Delivered}, notificationstore.DeliveryUnknown},
		{"retryable refusal", botinteraction.SendResult{Outcome: botinteraction.NotDelivered, Retryable: true}, notificationstore.DeliveryFailed},
		{"invalid recipient", botinteraction.SendResult{Outcome: botinteraction.Rejected, Code: "invalid_staff"}, notificationstore.DeliveryTargetUnavailable},
	} {
		t.Run(row.name, func(t *testing.T) {
			store := newExecutionTrialTestStore()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			sends := 0
			sender := executionPushFunc(func(transport context.Context, bot domain.NotificationBot, credential botinteraction.Credential, msg botinteraction.OutboundMessage) botinteraction.SendResult {
				sends++
				deadline, bounded := transport.Deadline()
				if !store.began || !bounded || deadline.After(store.intent.Deadline) || bot.ID != store.request.BotID ||
					credential.Secret != store.intent.Secret || msg.ChatID != store.request.TargetID ||
					msg.SendKey != store.intent.SendKey || msg.ChatType != "single" || strings.Contains(msg.Text, store.intent.Secret) {
					t.Fatal("trial did not use the committed provider scope")
				}
				stop() // preserve an observed result even if the HTTP client disconnects.
				return row.outcome
			})
			trial, err := NewExecutionTrialService(store, sender)
			if err != nil {
				t.Fatal(err)
			}
			first, err := trial.Send(ctx, store.request)
			if err != nil || first.Status != row.want || first.ID != store.intent.ID || (first.Target != nil) != (row.want == notificationstore.DeliverySent) ||
				strings.Contains(first.Detail, store.intent.Secret) || store.result.RetryAfter != 0 {
				t.Fatalf("trial did not persist scoped evidence: %v", err)
			}
			replay, err := trial.Send(t.Context(), store.request)
			if err != nil || replay.ID != first.ID || replay.Status != first.Status || sends != 1 {
				t.Fatalf("same request key did not replay its receipt: sends=%d error=%v", sends, err)
			}
		})
	}
}

func TestExecutionTrialNeverSendsMismatchedOrAlreadyStartedIntent(t *testing.T) {
	for _, alreadyStarted := range []bool{false, true} {
		store := newExecutionTrialTestStore()
		if alreadyStarted {
			store.began = true
		} else {
			store.intent.Target.ID = "foreign-user"
		}
		trial, err := NewExecutionTrialService(store, executionPushFunc(func(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.OutboundMessage) botinteraction.SendResult {
			t.Fatal("unexpected or replayed trial called the provider")
			return botinteraction.SendResult{}
		}))
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := trial.Send(t.Context(), store.request)
		if alreadyStarted && (err != nil || receipt.Status != notificationstore.DeliverySending) || !alreadyStarted && err == nil {
			t.Fatalf("invalid trial fence: alreadyStarted=%v status=%q err=%v", alreadyStarted, receipt.Status, err)
		}
	}
}
