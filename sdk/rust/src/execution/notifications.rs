// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum NotificationCall {
    Inspect {
        id: String,
    },
    Tenant {
        id: String,
    },
    ConfirmTenant {
        id: String,
        input: TenantConfirmation,
    },
    TestBot {
        id: String,
        request_id: Option<String>,
    },
    VerifyTarget {
        id: String,
        request_id: Option<String>,
        target_id: String,
    },
    ListDeliveries {
        project_id: String,
    },
    DeliveryAction {
        delivery_id: String,
        project_id: String,
        kind: DeliveryAction,
        request_id: Option<String>,
        expected_generation: Option<String>,
    },
    ListPending {
        project_id: String,
    },
    InteractionAction {
        interaction_id: String,
        kind: InteractionAction,
        input: ManualAction,
    },
    Preview {
        input: PreviewInput,
    },
    GetDraft {
        id: String,
    },
    ConfirmDraft {
        id: String,
        input: DraftConfirmation,
    },
    CancelDraft {
        id: String,
    },
    ListBindings,
    RevokeBinding {
        id: String,
    },
    ClaimBinding {
        token: String,
    },
    BindingStatus {
        token: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryAction {
    Retry,
    Confirm,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InteractionAction {
    Confirm,
    Resend,
    PushResend,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantConfirmation {
    config_version: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rediscover: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualAction {
    action_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewInput {
    project_id: String,
    binding: NotificationBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_type: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct NotificationBinding {
    bot_id: String,
    events: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ai_instruction: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    waiting_policy: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct DraftConfirmation {
    #[serde(skip_serializing_if = "Option::is_none")]
    choices: Option<Vec<DraftChoice>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct DraftChoice {
    index: u32,
    workflow_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    repository_id: Option<String>,
    start: bool,
}

impl NotificationCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, id, body) = match self {
            Self::Inspect { id } => (Operation::InspectBotInteractions, Some(id), None),
            Self::Tenant { id } => (Operation::GetNotificationBotTenant, Some(id), None),
            Self::ConfirmTenant { id, input } => (
                Operation::ConfirmNotificationBotTenant,
                Some(id),
                Some(encode_body(input)?),
            ),
            Self::TestBot { id, .. } => (Operation::TestNotificationBot, Some(id), None),
            Self::VerifyTarget { id, target_id, .. } => (
                Operation::VerifyBotPushTarget,
                Some(id),
                Some(encode_body(&json!({"targetId":target_id}))?),
            ),
            Self::ListDeliveries { .. } => (Operation::ListNotificationDeliveries, None, None),
            Self::DeliveryAction {
                delivery_id, kind, ..
            } => {
                let operation = match kind {
                    DeliveryAction::Retry => Operation::RetryNotificationDelivery,
                    DeliveryAction::Confirm => Operation::ConfirmNotificationDelivery,
                };
                (operation, Some(delivery_id), None)
            }
            Self::ListPending { .. } => (Operation::ListPendingBotInteractions, None, None),
            Self::InteractionAction {
                interaction_id,
                kind,
                input,
            } => {
                let operation = match kind {
                    InteractionAction::Confirm => Operation::ConfirmBotInteraction,
                    InteractionAction::Resend => Operation::ResendBotInteraction,
                    InteractionAction::PushResend => Operation::PushResendBotInteraction,
                };
                (operation, Some(interaction_id), Some(encode_body(input)?))
            }
            Self::Preview { input } => (
                Operation::PreviewNotification,
                None,
                Some(encode_body(input)?),
            ),
            Self::GetDraft { id } => (Operation::GetBotDraft, Some(id), None),
            Self::ConfirmDraft { id, input } => (
                Operation::ConfirmBotDraft,
                Some(id),
                Some(encode_body(input)?),
            ),
            Self::CancelDraft { id } => (Operation::CancelBotDraft, Some(id), None),
            Self::ListBindings => (Operation::ListBotUserBindings, None, None),
            Self::RevokeBinding { id } => (Operation::RevokeBotUserBinding, Some(id), None),
            Self::ClaimBinding { token } => (
                Operation::ClaimBotUserBinding,
                None,
                Some(encode_body(&json!({"token":token}))?),
            ),
            Self::BindingStatus { token } => (
                Operation::BotUserBindingStatus,
                None,
                Some(encode_body(&json!({"token":token}))?),
            ),
        };
        let id = id.map(String::as_str);
        let mut request = read_request(operation, base, id.as_slice(), "application/json", false)?;
        request.body = body;
        let query = match self {
            Self::ListDeliveries { project_id } | Self::ListPending { project_id } => {
                [Some(("projectId", project_id.as_str())), None, None]
            }
            Self::DeliveryAction {
                project_id,
                request_id,
                expected_generation,
                ..
            } => [
                Some(("projectId", project_id.as_str())),
                request_id.as_deref().map(|id| ("requestId", id)),
                expected_generation
                    .as_deref()
                    .map(|version| ("expectedGeneration", version)),
            ],
            Self::VerifyTarget { request_id, .. } | Self::TestBot { request_id, .. } => [
                request_id.as_deref().map(|id| ("requestId", id)),
                None,
                None,
            ],
            _ => [None; 3],
        };
        for (name, value) in query.into_iter().flatten() {
            request.url.query_pairs_mut().append_pair(name, value);
        }
        Ok(request)
    }
}
