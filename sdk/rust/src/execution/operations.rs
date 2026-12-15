// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum OperationsCall {
    GetPreferences,
    SavePreferences {
        input: Preferences,
    },
    ListSpaces {
        project_id: String,
    },
    CreateSpace {
        input: SpaceInput,
    },
    ListSchedules,
    SchedulerBootstrap,
    ListNativeProjectSchedules {
        project_id: String,
    },
    SaveNativeProjectSchedule {
        project_id: String,
        schedule_id: String,
        input: NativeProjectScheduleInput,
    },
    ListNativeProjectScheduleOccurrences {
        project_id: String,
        schedule_id: String,
    },
    ListTasks,
    GetTask {
        task_id: String,
    },
    CreateSchedule {
        input: ScheduleInput,
    },
    SaveSchedule {
        input: ScheduleInput,
    },
    ListSharedSchedules,
    SharedScheduleVersions {
        shared_task_id: String,
    },
    PublishSharedSchedule {
        job_id: String,
        input: SharedSchedulePublication,
    },
    SetScheduleEnabled {
        job_id: String,
        enabled: bool,
    },
    RunSchedule {
        job_id: String,
    },
    DeleteSchedule {
        job_id: String,
    },
    ScheduleHistory {
        job_id: String,
        project_id: Option<String>,
    },
    ScheduleDashboard {
        project_id: String,
        #[serde(flatten)]
        filters: ScheduleDashboardFilters,
    },
    GetEvolutionOverview {
        project_id: String,
    },
    GetAnalytics {
        project_id: Option<String>,
        #[serde(flatten)]
        filters: AnalyticsFilters,
    },
    ListWorkflowMetrics {
        project_id: Option<String>,
    },
    ListInsightSources {
        project_id: Option<String>,
    },
    CreateInsightSource {
        input: InsightSourceInput,
    },
    RevokeInsightSource {
        id: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDashboardFilters {
    job_id: Option<String>,
    status: Option<String>,
    since: Option<String>,
    q: Option<String>,
    offset: Option<u32>,
    limit: Option<u32>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Preferences {
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace_driver: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proactive_roles: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proactive_sops: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    steer_on_send: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    #[serde(flatten)]
    extensions: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SpaceInput {
    project_id: String,
    title: String,
    summary: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

/// MongoDB fixed-Runner project trigger settings. Use version zero to create
/// the schedule and its current version to edit or disable it.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeProjectScheduleInput {
    pub name: String,
    pub workflow_id: String,
    pub runner_id: String,
    pub cron: String,
    pub enabled: bool,
    pub version: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NativeProjectSchedule {
    pub id: String,
    pub project_id: String,
    pub name: String,
    pub workflow_id: String,
    pub runner_id: String,
    pub cron: String,
    pub enabled: bool,
    pub version: i64,
    pub next_run_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NativeProjectScheduleKey {
    pub project_id: String,
    pub schedule_id: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NativeProjectOccurrenceId {
    pub schedule: NativeProjectScheduleKey,
    pub due_at: String,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NativeProjectOccurrenceStatus {
    Claimed,
    Succeeded,
    Failed,
    Skipped,
    Canceled,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NativeProjectScheduleOccurrence {
    pub id: NativeProjectOccurrenceId,
    pub version: i64,
    pub workflow_id: String,
    pub runner_id: String,
    pub status: NativeProjectOccurrenceStatus,
    pub reason: Option<String>,
    pub issue_id: Option<String>,
    pub task_id: Option<String>,
    pub run_id: Option<String>,
    pub finished_at: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedSchedulePublication {
    #[serde(skip_serializing_if = "Option::is_none")]
    base_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<Vec<SharedScheduleParameter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    change_note: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct SharedScheduleParameter {
    name: String,
    label: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsFilters {
    origin: Option<String>,
    workflow_id: Option<String>,
    from: Option<String>,
    to: Option<String>,
    scope: Option<String>,
    dashboard: Option<String>,
    user_id: Option<String>,
    issue_source: Option<String>,
    requirements_only: Option<String>,
    grain: Option<String>,
    tz: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InsightSourceInput {
    project_id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_in_days: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_mappings: Option<BTreeMap<String, i64>>,
}

impl OperationsCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resources, body): (_, Vec<&str>, _) = match self {
            Self::GetPreferences => (Operation::GetAssistantPreferences, vec![], None),
            Self::SavePreferences { input } => (
                Operation::UpdateAssistantPreferences,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ListSpaces { .. } => (Operation::ListCollaborationSpaces, vec![], None),
            Self::CreateSpace { input } => (
                Operation::CreateCollaborationSpace,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ListSchedules => (Operation::ListScheduleJobs, vec![], None),
            Self::SchedulerBootstrap => (Operation::GetBootstrap, vec![], None),
            Self::ListNativeProjectSchedules { project_id } => (
                Operation::ListNativeProjectSchedules,
                vec![project_id],
                None,
            ),
            Self::SaveNativeProjectSchedule {
                project_id,
                schedule_id,
                input,
            } => (
                Operation::SaveNativeProjectSchedule,
                vec![project_id, schedule_id],
                Some(encode_body(input)?),
            ),
            Self::ListNativeProjectScheduleOccurrences {
                project_id,
                schedule_id,
            } => (
                Operation::ListNativeProjectScheduleOccurrences,
                vec![project_id, schedule_id],
                None,
            ),
            Self::ListTasks => (Operation::ListTasks, vec![], None),
            Self::GetTask { task_id } => (Operation::GetTask, vec![task_id], None),
            Self::CreateSchedule { input } => (
                Operation::CreateScheduleJob,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::SaveSchedule { input } => (
                Operation::UpsertScheduleJob,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ListSharedSchedules => (Operation::ListSharedScheduleTasks, vec![], None),
            Self::SharedScheduleVersions { shared_task_id } => (
                Operation::ListSharedScheduleVersions,
                vec![shared_task_id],
                None,
            ),
            Self::PublishSharedSchedule { job_id, input } => (
                Operation::PublishSharedScheduleVersion,
                vec![job_id],
                Some(encode_body(input)?),
            ),
            Self::SetScheduleEnabled { job_id, enabled } => (
                Operation::SetScheduleJobEnabled,
                vec![job_id],
                Some(encode_body(&json!({"enabled": enabled}))?),
            ),
            Self::RunSchedule { job_id } => {
                (Operation::RunScheduleJob, vec![job_id], Some("{}".into()))
            }
            Self::DeleteSchedule { job_id } => (Operation::DeleteScheduleJob, vec![job_id], None),
            Self::ScheduleHistory { .. } => (Operation::ListScheduleJobExecutions, vec![], None),
            Self::ScheduleDashboard { .. } => {
                (Operation::ScheduleJobExecutionDashboard, vec![], None)
            }
            Self::GetEvolutionOverview { .. } => (Operation::GetEvolutionOverview, vec![], None),
            Self::GetAnalytics { .. } => (Operation::GetAnalytics, vec![], None),
            Self::ListWorkflowMetrics { .. } => (Operation::ListWorkflowMetrics, vec![], None),
            Self::ListInsightSources { .. } => (Operation::ListInsightSources, vec![], None),
            Self::CreateInsightSource { input } => (
                Operation::CreateInsightSource,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::RevokeInsightSource { id } => (Operation::RevokeInsightSource, vec![id], None),
        };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        let project_id = match self {
            Self::ListSpaces { project_id }
            | Self::GetEvolutionOverview { project_id }
            | Self::ScheduleDashboard { project_id, .. } => Some(project_id.as_str()),
            Self::ScheduleHistory { project_id, .. }
            | Self::GetAnalytics { project_id, .. }
            | Self::ListWorkflowMetrics { project_id }
            | Self::ListInsightSources { project_id } => project_id.as_deref(),
            _ => None,
        };
        if let Some(project_id) = project_id.filter(|id| !id.is_empty()) {
            request
                .url
                .query_pairs_mut()
                .append_pair("projectId", project_id);
        }
        match self {
            Self::ScheduleHistory { job_id, .. } => {
                request.url.query_pairs_mut().append_pair("jobId", job_id);
            }
            Self::ScheduleDashboard { filters, .. } => {
                let offset = filters.offset.map(|number| number.to_string());
                let limit = filters.limit.map(|number| number.to_string());
                for (name, value) in [
                    ("jobId", filters.job_id.as_deref()),
                    ("status", filters.status.as_deref()),
                    ("since", filters.since.as_deref()),
                    ("q", filters.q.as_deref()),
                    ("offset", offset.as_deref()),
                    ("limit", limit.as_deref()),
                ] {
                    if let Some(value) = value {
                        request.url.query_pairs_mut().append_pair(name, value);
                    }
                }
            }
            Self::GetAnalytics { filters, .. } => {
                for (name, value) in [
                    ("origin", &filters.origin),
                    ("workflowId", &filters.workflow_id),
                    ("from", &filters.from),
                    ("to", &filters.to),
                    ("scope", &filters.scope),
                    ("dashboard", &filters.dashboard),
                    ("userId", &filters.user_id),
                    ("issueSource", &filters.issue_source),
                    ("requirementsOnly", &filters.requirements_only),
                    ("grain", &filters.grain),
                    ("tz", &filters.tz),
                ] {
                    if let Some(value) = value {
                        request.url.query_pairs_mut().append_pair(name, value);
                    }
                }
            }
            _ => {}
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(input: Value) -> ExecutionRequest {
        let call: OperationsCall = serde_json::from_value(input).unwrap();
        call.request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn creates_without_an_id_and_publishes_an_explicit_base_version() {
        let input = json!({"projectId":"project-a","name":"Daily summary","enabled":false,"skipDispatch":true});
        let create = compile(json!({"action":"createSchedule","input":input}));
        assert_eq!(create.method, "POST");
        assert_eq!(create.url.path(), "/team/mantis/api/schedule-jobs");
        assert_eq!(
            serde_json::from_str::<Value>(&create.body.unwrap()).unwrap(),
            input
        );
        let input = json!({"baseVersion":0,"prompt":"Review {{params.days}} days","parameters":[
            {"name":"days","label":"Days","type":"integer","required":false,"default":"7"}
        ]});
        let published =
            compile(json!({"action":"publishSharedSchedule","jobId":"job #1","input":input}));
        assert_eq!(
            published.url.path(),
            "/team/mantis/api/schedule-jobs/job%20%231/publish"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&published.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn schedule_save_preserves_advanced_fields_and_toggle_only_updates_enabled() {
        let input = json!({"id":"job-a", "projectId":"project-a","name":"Nightly", "enabled":false,"useIssueWorkflow":true,
            "workflowId":"fallback","assistantSessionMode":"fixed","notifications":[{"botId":"notify","events":["failed"]}]});
        let save = compile(json!({"action":"saveSchedule","input":input}));
        assert_eq!(save.method, "PUT");
        assert_eq!(save.url.path(), "/team/mantis/api/schedule-jobs");
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            input
        );
        let disabled =
            compile(json!({"action":"setScheduleEnabled","jobId":"job-a","enabled":false}));
        assert_eq!(disabled.method, "POST");
        assert_eq!(
            disabled.url.path(),
            "/team/mantis/api/schedule-jobs/job-a/enabled"
        );
        assert_eq!(disabled.body.as_deref(), Some(r#"{"enabled":false}"#));
    }

    #[test]
    fn native_project_schedule_compiles_versioned_calls_under_the_team_prefix() {
        fn compile_workbench(call: Value) -> ExecutionRequest {
            let request: crate::execution::WorkbenchCall =
                serde_json::from_value(json!({"operation":"operations","call":call})).unwrap();
            request
                .request(&Url::parse("https://example.test/team/mantis/").unwrap())
                .unwrap()
        }
        let input = json!({"name":"Project check","workflowId":"loop","runnerId":"runner",
            "cron":"15 8 * * 1","enabled":false,"version":7});
        let save = compile_workbench(json!({"action":"saveNativeProjectSchedule",
            "projectId":"team / test","scheduleId":"monday","input":input}));
        assert_eq!(save.method, "PUT");
        assert_eq!(
            save.url.path(),
            "/team/mantis/api/projects/team%20%2F%20test/schedule-jobs/monday"
        );
        assert!(save.url.query().is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            input
        );
        let list = compile_workbench(
            json!({"action":"listNativeProjectSchedules","projectId":"team / test"}),
        );
        assert_eq!(list.method, "GET");
        assert_eq!(
            list.url.path(),
            "/team/mantis/api/projects/team%20%2F%20test/schedule-jobs"
        );
        assert!(list.body.is_none());
        let occurrences =
            compile_workbench(json!({"action":"listNativeProjectScheduleOccurrences",
            "projectId":"team / test","scheduleId":"monday"}));
        assert_eq!(occurrences.method, "GET");
        assert_eq!(
            occurrences.url.path(),
            "/team/mantis/api/projects/team%20%2F%20test/schedule-jobs/monday/occurrences"
        );
        assert!(occurrences.body.is_none());
    }

    #[test]
    fn native_project_schedule_input_and_receipt_keep_their_contract() {
        let disabled: NativeProjectSchedule = serde_json::from_value(json!({"id":"weekly","projectId":"project",
            "name":"Weekly check","workflowId":"loop","runnerId":"runner","cron":"0 8 * * 1","enabled":false,"version":2})).unwrap();
        assert_eq!(disabled.version, 2);
        assert_eq!(disabled.next_run_at, None);
        let skipped: NativeProjectScheduleOccurrence = serde_json::from_value(json!({
            "id":{"schedule":{"projectId":"project","scheduleId":"weekly"},"dueAt":"2026-12-14T00:00:00Z"},
            "version":2,"workflowId":"loop","runnerId":"runner","status":"skipped","reason":"no_eligible_issue",
            "finishedAt":"2026-12-14T00:00:01Z"
        })).unwrap();
        assert_eq!(skipped.id.schedule.schedule_id, disabled.id);
        assert_eq!(skipped.status, NativeProjectOccurrenceStatus::Skipped);
        assert!(skipped.task_id.is_none() && skipped.run_id.is_none());
        assert!(
            serde_json::from_value::<NativeProjectScheduleInput>(json!({
                "name":"Project check","workflowId":"loop","runnerId":"runner","cron":"15 8 * * 1",
                "enabled":true,"version":0,"assistantPrompt":"unsupported"
            }))
            .is_err()
        );
        assert!(serde_json::from_value::<NativeProjectScheduleInput>(json!({
            "name":"Project check","workflowId":"loop","runnerId":"runner","cron":"15 8 * * 1","enabled":true
        })).is_err());
    }

    #[test]
    fn preference_edits_preserve_the_existing_review_settings() {
        let input = json!({"workspaceDriver":"native","proactiveRoles":false,
            "proactiveSops":true,"steerOnSend":false,"instructions":"Keep reports short.",
            "approvalReviewMode":"api","approvalReviewApi":{"baseUrl":"https://example.test/v1",
                "model":"reviewer","protocol":"responses","apiKeyConfigured":true}});
        let request = compile(json!({"action":"savePreferences","input":input}));
        assert_eq!(request.method, "PUT");
        assert_eq!(request.url.path(), "/team/mantis/api/assistant/preferences");
        assert_eq!(
            serde_json::from_str::<Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn history_and_analytics_keep_project_and_filters_under_the_portal_prefix() {
        let history = compile(
            json!({"action":"scheduleHistory","projectId":"project & team","jobId":"job-a"}),
        );
        assert_eq!(
            history.url.path(),
            "/team/mantis/api/schedule-job-executions"
        );
        let query = history.url.query_pairs().collect::<Vec<_>>();
        assert_eq!(query[0], ("projectId".into(), "project & team".into()));
        assert_eq!(query[1], ("jobId".into(), "job-a".into()));
        let analytics =
            compile(json!({"action":"getAnalytics","projectId":"project-a","origin":"external"}));
        assert_eq!(
            analytics.url.as_str(),
            "https://example.test/team/mantis/api/analytics?projectId=project-a&origin=external"
        );
    }

    #[test]
    fn analytics_keeps_dashboard_flags_and_the_local_time_zone() {
        let request = compile(json!({
            "action":"getAnalytics", "scope":"overview", "dashboard":"1", "userId":"12", "issueSource":"tapd",
            "requirementsOnly":"0", "grain":"week", "tz":"Asia/Shanghai", "from":"2026-12-07T08:00:00+08:00",
            "to":"2026-12-13T08:00:00+08:00", "workflowId":"flow #1"
        }));
        let filters: BTreeMap<_, _> = request.url.query_pairs().into_owned().collect();
        assert_eq!(filters.len(), 10);
        assert_eq!(filters["tz"], "Asia/Shanghai");
        assert_eq!(filters["requirementsOnly"], "0");
        assert_eq!(filters["scope"], "overview");
        assert_eq!(filters["workflowId"], "flow #1");
        assert_eq!(filters["from"], "2026-12-07T08:00:00+08:00");
    }
}
