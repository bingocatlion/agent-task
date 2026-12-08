package repo

import (
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestStopBotPreservesOriginalTrialReceipts(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	testStopBotPreservesOriginalTrialReceipts(t, s)
}

func TestMySQLStopBotPreservesOriginalTrialReceipts(t *testing.T) {
	testStopBotPreservesOriginalTrialReceipts(t, openBotMySQL(t))
}

func testStopBotPreservesOriginalTrialReceipts(t *testing.T, s *Store) {
	t.Helper()
	id := "stop-trial-" + randomHex(8)
	bot := domain.NotificationBot{
		ID: id, BotID: id, ProjectID: "test", Name: "test", Enabled: true,
		Target: &domain.BotChat{ID: "group", Type: "group", Name: "group"},
	}
	bot, err := s.SaveNotificationBotChecked(bot, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.DeleteNotificationBot(id); err != nil {
			t.Error(err)
		}
	})
	cases := []struct {
		key, status, outcome string
		started              bool
	}{
		{key: "before", status: "cancelled", outcome: "not_delivered"},
		{key: "after", status: "send_unknown", outcome: "unknown", started: true},
	}
	reserve := func(key, lease string) (domain.NotificationDelivery, bool, error) {
		return s.ReservePushTrial(t.Context(), domain.NotificationDelivery{
			BotID: bot.ID, ProjectID: bot.ProjectID, EventType: "test", TargetID: bot.Target.ID,
			TargetType: bot.Target.Type, Status: "sending", LeaseToken: lease,
		}, bot, domain.BotUserBinding{}, PushTrialRequest{ActorID: 1, Action: "test", RequestID: key})
	}
	for _, scenario := range cases {
		item, created, err := reserve(scenario.key, scenario.key)
		if err != nil || !created {
			t.Fatalf("reserve %s: %t %v", scenario.key, created, err)
		}
		if scenario.started {
			if _, _, resumed, err := s.BeginWeComTrial(item, bot.ConfigVersion); err != nil || resumed {
				t.Fatalf("stamp intent: resumed %t, %v", resumed, err)
			}
		}
	}
	disabled := bot
	disabled.Enabled = false
	if _, err := s.SaveNotificationBotChecked(disabled, "", &bot.ConfigVersion); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range cases {
		item, created, err := reserve(scenario.key, "retry")
		if err != nil || created || item.Status != scenario.status || item.LeaseToken != "" ||
			!strings.Contains(item.TrialReceipt, `"outcome":"`+scenario.outcome+`"`) ||
			(item.SendStartedAtUS > 0) != scenario.started {
			t.Fatalf("replay %s: created %t, status %q, receipt %q, timestamp %d, error %v",
				scenario.key, created, item.Status, item.TrialReceipt, item.SendStartedAtUS, err)
		}
	}
}
