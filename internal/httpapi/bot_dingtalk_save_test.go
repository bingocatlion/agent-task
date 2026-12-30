package httpapi

import (
	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

// stubChannel verifies credentials against a fixed secret.
type stubChannel struct{ kind string }

func (s stubChannel) Kind() string { return s.kind }
func (s stubChannel) Verify(_ context.Context, _ domain.NotificationBot, cred botinteraction.Credential) (botinteraction.Verification, error) {
	if cred.Secret != "good" {
		return botinteraction.Verification{}, errors.New("钉钉拒绝了 Client ID 或 Client Secret（invalid）")
	}
	return botinteraction.Verification{}, nil
}
func (s stubChannel) Connect(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.InboundSink) (botinteraction.Conn, error) {
	return nil, errors.New("not used")
}

func TestDingTalkBotSaveRequiresCorpIdAndVerifiesCredentials(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	nh := &notificationHandlers{deps: &deps{repo: f.s, engine: f.e}, service: notification.New(f.s)}
	nh.service.Interactions.RegisterChannel(stubChannel{botinteraction.ChannelDingTalk})
	create := func(body map[string]any) (int, map[string]any) {
		rec := cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-bots", body, nh.bots, nil, true)
		var out map[string]any
		json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}
	base := func() map[string]any {
		return map[string]any{"projectId": "platform", "name": "钉钉", "channel": "dingtalk", "botId": "ding-app", "secret": "good", "enabled": true, "interactionEnabled": true}
	}
	if code, out := create(base()); code != 400 || out["code"] != "tenant_required" {
		t.Fatalf("missing CorpId = %d %v", code, out)
	}
	bad := base()
	bad["tenantKey"], bad["secret"] = "ding-corp", "wrong"
	if code, out := create(bad); code != 400 || out["code"] != "credential_invalid" {
		t.Fatalf("bad secret = %d %v", code, out)
	}
	if bots, _ := f.s.NotificationBots("platform"); len(bots) != 0 {
		t.Fatalf("saved after a failed verification: %+v", bots)
	}
	auto := base()
	auto["tenantKey"], auto["writeApproval"] = "ding-corp", "auto"
	if code, _ := create(auto); code != 400 {
		t.Fatalf("auto write on DingTalk = %d", code)
	}
	badTemplate := base()
	badTemplate["tenantKey"] = "ding-corp"
	badTemplate["cardTemplateId"] = "tpl id"
	if code, _ := create(badTemplate); code != 400 {
		t.Fatalf("bad template id = %d", code)
	}
	ok := base()
	ok["tenantKey"] = " ding-corp "
	ok["writeApproval"] = "confirm"
	ok["cardTemplateId"] = " tpl-123.schema "
	code, out := create(ok)
	if code != 200 || out["tenantExpected"] != "ding-corp" || out["tenantState"] != domain.BotTenantAwaiting || out["writeApproval"] != "confirm" || out["credentialFormat"] != "encrypted" || out["cardTemplateId"] != "tpl-123.schema" {
		t.Fatalf("create = %d %v", code, out)
	}
	id := out["id"].(string)
	// Locked: the enterprise can no longer be changed.
	stored, _ := f.s.NotificationBot(id)
	if _, err := f.s.RecordBotTenantCandidate(id, "ding-corp", "e1", stored.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	stored, _ = f.s.NotificationBot(id)
	update := map[string]any{"projectId": "platform", "name": "钉钉", "channel": "dingtalk", "botId": "ding-app", "enabled": true, "interactionEnabled": true, "tenantKey": "other-corp", "configVersion": stored.ConfigVersion}
	rec := cvBDirectHandlerRequest(t, f, http.MethodPut, "/api/notification-bots/"+id, update, nh.bot, map[string]string{"id": id}, true)
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "immutable_field") {
		t.Fatalf("locked CorpId change = %d %s", rec.Code, rec.Body.String())
	}
	update["tenantKey"] = "ding-corp"
	update["name"] = "钉钉改名"
	rec = cvBDirectHandlerRequest(t, f, http.MethodPut, "/api/notification-bots/"+id, update, nh.bot, map[string]string{"id": id}, true)
	if rec.Code != 200 {
		t.Fatalf("rename = %d %s", rec.Code, rec.Body.String())
	}
}

type tenantMetadataChannel struct {
	stubChannel
	verify func(botinteraction.Credential) (botinteraction.Verification, error)
}

func (c tenantMetadataChannel) Verify(_ context.Context, _ domain.NotificationBot, credential botinteraction.Credential) (botinteraction.Verification, error) {
	return c.verify(credential)
}

type tenantMetadataProjects struct {
	*repo.ProjectsRepo
	beforeRead func()
}

func (p tenantMetadataProjects) ProjectMembership(id string) (domain.Project, bool, error) {
	p.beforeRead()
	return p.ProjectsRepo.ProjectMembership(id)
}

func TestDingTalkTenantMetadataRechecksCurrentConfigurationAndMembership(t *testing.T) {
	for _, name := range []string{"unchanged", "membership changed during verification", "rotated during verification", "rotated before write"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
			t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
			f := cvBNewHTTPFixture(t)
			owner := f.user.ID
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(f.s.PutUser(domain.User{LoginName: "notification-bot-manager"}))
			actor, ok := f.s.UserByLoginName("notification-bot-manager")
			if !ok {
				t.Fatal("fixture bot manager was not created")
			}
			f.user = actor
			const projectID, botID = "tenant-metadata-project", "tenant-metadata-bot"
			must(f.s.PutProject(domain.Project{ID: projectID, Name: "Tenant metadata", OwnerID: owner,
				Members: []domain.ProjectMember{{UserID: actor.ID, Role: domain.ProjectRoleMember}}}))
			original, err := f.s.SaveNotificationBotChecked(domain.NotificationBot{ID: botID, ProjectID: projectID, OwnerID: actor.ID,
				Name: "Tenant metadata", BotID: "metadata-application", Channel: domain.BotChannelDingTalk, Enabled: true,
				TenantName: "Original enterprise"}, "fixture-original-secret", nil)
			must(err)
			rotate := func() {
				t.Helper()
				current, err := f.s.NotificationBot(botID)
				must(err)
				_, err = f.s.SaveNotificationBotChecked(current, "fixture-rotated-secret", &current.ConfigVersion)
				must(err)
			}
			const verifiedName = "Enterprise returned for the original credential"
			service := notification.New(f.s)
			checks := 0
			service.Interactions.RegisterChannel(tenantMetadataChannel{stubChannel: stubChannel{kind: domain.BotChannelDingTalk},
				verify: func(credential botinteraction.Credential) (botinteraction.Verification, error) {
					checks++
					if credential.Secret != "fixture-original-secret" {
						t.Fatal("provider did not receive the original configuration credential")
					}
					switch name {
					case "membership changed during verification":
						project, found := f.s.Project(projectID)
						if !found {
							t.Fatal("fixture project was not created")
						}
						project.Members[0].Role = domain.ProjectRoleViewer
						must(f.s.PutProject(project))
					case "rotated during verification":
						rotate()
					}
					return botinteraction.Verification{TenantKey: "fixture-original-tenant", TenantName: verifiedName}, nil
				}})
			membershipReads := 0
			projects := tenantMetadataProjects{ProjectsRepo: f.s.ProjectsRepo, beforeRead: func() {
				membershipReads++
				if name == "rotated before write" && membershipReads == 2 {
					rotate()
				}
			}}
			h := &notificationHandlers{deps: &deps{repo: f.s, projectAccess: projects}, service: service}
			response := cvBDirectHandlerRequest(t, f, http.MethodGet, "/api/notification-bots/"+botID+"/tenant", nil, h.tenant, map[string]string{"id": botID}, true)
			if checks != 1 {
				t.Fatalf("provider verification calls = %d, want 1", checks)
			}
			current, err := f.s.NotificationBot(botID)
			must(err)
			if name == "unchanged" {
				if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), verifiedName) || current.TenantName != verifiedName || current.ConfigVersion != original.ConfigVersion {
					t.Fatalf("current enterprise metadata was not refreshed: status=%d, name=%q, version=%d", response.Code, current.TenantName, current.ConfigVersion)
				}
				return
			}
			wantStatus, wantVersion, wantCredential := http.StatusConflict, original.ConfigVersion+1, original.CredentialVersion+1
			if name == "membership changed during verification" {
				wantStatus, wantVersion, wantCredential = http.StatusForbidden, original.ConfigVersion, original.CredentialVersion
			}
			if response.Code != wantStatus || strings.Contains(response.Body.String(), verifiedName) || current.TenantName != original.TenantName ||
				current.ConfigVersion != wantVersion || current.CredentialVersion != wantCredential || (wantStatus == http.StatusConflict && !strings.Contains(response.Body.String(), "config_changed")) {
				t.Fatalf("tenant-name probe accepted stale authority: status=%d, name=%q, revision=%d", response.Code, current.TenantName, current.ConfigVersion)
			}
		})
	}
}
