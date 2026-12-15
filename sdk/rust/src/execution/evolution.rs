// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum EvolutionCall {
    Overview {
        project_id: Option<String>,
        days: Option<String>,
    },
    Diagnose {
        input: Diagnosis,
    },
    Findings {
        project_id: Option<String>,
        status: Option<String>,
    },
    FindingRuns {
        finding_id: String,
        cluster: Option<String>,
    },
    DismissFinding {
        finding_id: String,
        input: Reason,
    },
    SnoozeFinding {
        finding_id: String,
        input: Snooze,
    },
    Proposals {
        project_id: Option<String>,
        status: Option<String>,
    },
    CreateProposal {
        input: ProposalInput,
    },
    Proposal {
        proposal_id: String,
    },
    CompareReplay {
        proposal_id: String,
        replay_id: String,
    },
    ApproveProposal {
        proposal_id: String,
        input: ProposalDecision,
    },
    AdjustTraffic {
        proposal_id: String,
        input: Traffic,
    },
    RejectProposal {
        proposal_id: String,
        input: Note,
    },
    StartQueue {
        queue_id: String,
    },
    RejectQueue {
        queue_id: String,
    },
    Policies {
        project_id: Option<String>,
    },
    UpdatePolicy {
        asset_kind: String,
        asset_id: String,
        input: AssetPolicy,
    },
    Versions {
        asset_kind: String,
        asset_id: String,
    },
    Rollback {
        asset_kind: String,
        asset_id: String,
        input: RollbackInput,
    },
    Samples {
        project_id: Option<String>,
    },
    Feedback {
        run_id: String,
        input: RunFeedback,
    },
    PinSample {
        run_id: String,
        input: Note,
    },
    UnpinSample {
        run_id: String,
    },
    AssetPins {
        run_id: String,
    },
    UpdateDetection {
        project_id: Option<String>,
        input: Detection,
    },
    UpdateBudget {
        project_id: Option<String>,
        input: Budget,
    },
    Sops {
        project_id: Option<String>,
        days: Option<String>,
    },
    Sop {
        workflow_id: String,
        project_id: Option<String>,
        days: Option<String>,
    },
    UpdateSopPolicy {
        workflow_id: String,
        project_id: Option<String>,
        input: SopPolicy,
    },
    GenerateAssertions {
        workflow_id: String,
        project_id: Option<String>,
        input: AssertionPrompt,
    },
    SuggestAssertions {
        workflow_id: String,
        project_id: Option<String>,
        input: ProjectInput,
    },
    UpdateAssertions {
        workflow_id: String,
        project_id: Option<String>,
        input: Assertions,
    },
    ResetBaseline {
        workflow_id: String,
        project_id: Option<String>,
        input: ProjectInput,
    },
    WakeSop {
        workflow_id: String,
        project_id: Option<String>,
        input: ProjectInput,
    },
    OptimizeSop {
        workflow_id: String,
        project_id: Option<String>,
        input: ProjectModel,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Diagnosis {
    project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    days: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Reason {
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Snooze {
    #[serde(skip_serializing_if = "Option::is_none")]
    days: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProposalInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    finding_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProposalDecision {
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    force: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    percent: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_runs: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Traffic {
    percent: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Note {
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetPolicy {
    level: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackInput {
    version: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFeedback {
    detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    node_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Detection {
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Budget {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    daily_token_limit: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    monthly_token_limit: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SopPolicy {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wake: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    preferences: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_size: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AssertionPrompt {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    prompt: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Assertions {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assertions: Option<Vec<Assertion>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Assertion {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    // Assertion kinds use different artifact and expectation fields.
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectModel {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

impl EvolutionCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resources, query, body): (_, Vec<&str>, Vec<(&str, Option<&str>)>, _) =
            match self {
                Self::Overview { project_id, days } => (
                    Operation::GetEvolutionOverview,
                    vec![],
                    vec![
                        ("projectId", project_id.as_deref()),
                        ("days", days.as_deref()),
                    ],
                    None,
                ),
                Self::Diagnose { input } => (
                    Operation::DiagnoseEvolution,
                    vec![],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::Findings { project_id, status } => (
                    Operation::ListEvolutionFindings,
                    vec![],
                    vec![
                        ("projectId", project_id.as_deref()),
                        ("status", status.as_deref()),
                    ],
                    None,
                ),
                Self::FindingRuns {
                    finding_id,
                    cluster,
                } => (
                    Operation::GetEvolutionFindingRuns,
                    vec![finding_id],
                    vec![("cluster", cluster.as_deref())],
                    None,
                ),
                Self::DismissFinding { finding_id, input } => (
                    Operation::DismissEvolutionFinding,
                    vec![finding_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::SnoozeFinding { finding_id, input } => (
                    Operation::SnoozeEvolutionFinding,
                    vec![finding_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::Proposals { project_id, status } => (
                    Operation::ListEvolutionProposals,
                    vec![],
                    vec![
                        ("projectId", project_id.as_deref()),
                        ("status", status.as_deref()),
                    ],
                    None,
                ),
                Self::CreateProposal { input } => (
                    Operation::CreateEvolutionProposal,
                    vec![],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::Proposal { proposal_id } => (
                    Operation::GetEvolutionProposal,
                    vec![proposal_id],
                    vec![],
                    None,
                ),
                Self::CompareReplay {
                    proposal_id,
                    replay_id,
                } => (
                    Operation::CompareEvolutionReplay,
                    vec![proposal_id, replay_id],
                    vec![],
                    None,
                ),
                Self::ApproveProposal { proposal_id, input } => (
                    Operation::ApproveEvolutionProposal,
                    vec![proposal_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::AdjustTraffic { proposal_id, input } => (
                    Operation::AdjustEvolutionTraffic,
                    vec![proposal_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::RejectProposal { proposal_id, input } => (
                    Operation::RejectEvolutionProposal,
                    vec![proposal_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::StartQueue { queue_id } => (
                    Operation::StartEvolutionQueueItem,
                    vec![queue_id],
                    vec![],
                    Some("{}".into()),
                ),
                Self::RejectQueue { queue_id } => (
                    Operation::RejectEvolutionQueueItem,
                    vec![queue_id],
                    vec![],
                    Some("{}".into()),
                ),
                Self::Policies { project_id } => (
                    Operation::ListEvolutionPolicies,
                    vec![],
                    vec![("projectId", project_id.as_deref())],
                    None,
                ),
                Self::UpdatePolicy {
                    asset_kind,
                    asset_id,
                    input,
                } => (
                    Operation::PutEvolutionPolicy,
                    vec![asset_kind, asset_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::Versions {
                    asset_kind,
                    asset_id,
                } => (
                    Operation::GetEvolutionAssetVersions,
                    vec![asset_kind, asset_id],
                    vec![],
                    None,
                ),
                Self::Rollback {
                    asset_kind,
                    asset_id,
                    input,
                } => (
                    Operation::RollbackEvolutionAsset,
                    vec![asset_kind, asset_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::Samples { project_id } => (
                    Operation::ListEvolutionSamples,
                    vec![],
                    vec![("projectId", project_id.as_deref())],
                    None,
                ),
                Self::Feedback { run_id, input } => (
                    Operation::CreateEvolutionFeedback,
                    vec![run_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::PinSample { run_id, input } => (
                    Operation::PinEvolutionSample,
                    vec![run_id],
                    vec![],
                    Some(encode_body(input)?),
                ),
                Self::UnpinSample { run_id } => {
                    (Operation::UnpinEvolutionSample, vec![run_id], vec![], None)
                }
                Self::AssetPins { run_id } => {
                    (Operation::GetRunAssetPins, vec![run_id], vec![], None)
                }
                Self::UpdateDetection { project_id, input } => (
                    Operation::UpdateEvolutionSOPDetection,
                    vec![],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::UpdateBudget { project_id, input } => (
                    Operation::UpdateEvolutionBudget,
                    vec![],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::Sops { project_id, days } => (
                    Operation::ListEvolutionSOPs,
                    vec![],
                    vec![
                        ("projectId", project_id.as_deref()),
                        ("days", days.as_deref()),
                    ],
                    None,
                ),
                Self::Sop {
                    workflow_id,
                    project_id,
                    days,
                } => (
                    Operation::GetEvolutionSOP,
                    vec![workflow_id],
                    vec![
                        ("projectId", project_id.as_deref()),
                        ("days", days.as_deref()),
                    ],
                    None,
                ),
                Self::UpdateSopPolicy {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::UpdateEvolutionSOPPolicy,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::GenerateAssertions {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::GenerateEvolutionSOPAssertions,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::SuggestAssertions {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::SuggestEvolutionSOPAssertions,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::UpdateAssertions {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::UpdateEvolutionSOPAssertions,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::ResetBaseline {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::ResetEvolutionSOPBaseline,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::WakeSop {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::WakeEvolutionSOP,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
                Self::OptimizeSop {
                    workflow_id,
                    project_id,
                    input,
                } => (
                    Operation::OptimizeEvolutionSOP,
                    vec![workflow_id],
                    vec![("projectId", project_id.as_deref())],
                    Some(encode_body(input)?),
                ),
            };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        for (name, value) in query {
            if let Some(value) = value {
                request.url.query_pairs_mut().append_pair(name, value);
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preserves_scope_replay_ids_and_explicit_policy_and_assertion_updates() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let bind = |input| {
            serde_json::from_value::<EvolutionCall>(input)
                .unwrap()
                .request(&base)
                .unwrap()
        };
        let replay = bind(
            json!({"action":"compareReplay","proposalId":"proposal #1","replayId":"attempt +2"}),
        );
        assert_eq!(
            replay.url.path(),
            "/team/mantis/api/evolution/proposals/proposal%20%231/replays/attempt%20+2/compare"
        );
        let runs =
            bind(json!({"action":"findingRuns","findingId":"finding","cluster":"signal + #1"}));
        assert_eq!(runs.url.query(), Some("cluster=signal+%2B+%231"));
        let policy = bind(
            json!({"action":"updateSopPolicy","workflowId":"workflow","projectId":"team + 1","input":{
                "enabled":false,"model":"","batchSize":12,"preferences":[]
            }}),
        );
        assert_eq!(policy.method, "PUT");
        assert_eq!(policy.url.query(), Some("projectId=team+%2B+1"));
        assert_eq!(
            serde_json::from_str::<Value>(policy.body.as_deref().unwrap()).unwrap(),
            json!({"enabled":false,"model":"","batchSize":12,"preferences":[]})
        );
        let assertion = json!({"kind":"json_field","enabled":false,"fieldPath":"result.status","allowedValues":["ok"]});
        let assertions = bind(
            json!({"action":"updateAssertions","workflowId":"workflow","input":{"assertions":[assertion]}}),
        );
        assert_eq!(
            serde_json::from_str::<Value>(assertions.body.as_deref().unwrap()).unwrap()["assertions"]
                [0],
            assertion
        );
    }
}
