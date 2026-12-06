//! Lease discovery, progress, recovery and release commands for Hub Agents.

use super::{Claim, Error, HubClient, Identity, Lease, TaskDetail};
use serde::{Deserialize, Serialize};

/// Credentials returned after the Agent proves it holds the current generation.
#[derive(Deserialize)]
pub struct RecoveryCredential {
    pub recovery_token: String,
    pub expires_at: String,
}

/// A lease visible to its holder without returning the claim credential.
#[derive(Debug, Deserialize)]
pub struct ActiveLease {
    pub task_id: String,
    pub attempt: u64,
    pub lease_generation: u64,
    pub lease_until: String,
    pub review_feedback: Option<String>,
}

/// An effective rule binding present when the caller inspected its session.
#[derive(Debug, Deserialize)]
pub struct RuleVersion {
    pub slug: String,
    pub version: u64,
}

/// Role, current claims and rule revisions returned together by whoami.
#[derive(Debug, Deserialize)]
pub struct IdentityReport {
    #[serde(flatten)]
    pub identity: Identity,
    #[serde(default)]
    pub active_claims: Vec<ActiveLease>,
    #[serde(default)]
    pub rule_versions: Vec<RuleVersion>,
}

/// The submitted presence fields and the time of the first accepted update.
#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct PresenceReceipt {
    pub request_id: String,
    pub machine: Option<String>,
    pub model: Option<String>,
    pub reported_at: String,
}

/// The current Hub session and the receipt for a presence update.
#[derive(Debug, Deserialize)]
pub struct PresenceReport {
    #[serde(flatten)]
    pub report: IdentityReport,
    pub presence_receipt: PresenceReceipt,
}

/// An authenticated heartbeat with optional routing metadata and progress.
#[derive(Serialize)]
pub struct LeaseProgress<'a> {
    #[serde(flatten)]
    pub lease: Lease<'a>,
    pub lease_generation: Option<u64>,
    pub progress: &'a str,
    pub machine: Option<&'a str>,
    pub model: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuleTarget {
    Codex,
    Claude,
    Cursor,
}

/// The last merged rules digest for this task and client target.
#[derive(Serialize)]
pub struct TaskRuleBaseline<'a> {
    pub rules_target: RuleTarget,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub known_rules_digest: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct TaskRuleError {
    pub code: String,
    pub message: String,
}

/// Lease response with a fresh rule check, when supported by the Hub.
#[derive(Deserialize)]
pub struct TaskWithRuleNotice<T> {
    #[serde(flatten)]
    pub task: T,
    pub rules_target: Option<RuleTarget>,
    pub rules_digest: Option<String>,
    pub rules_changed: Option<bool>,
    pub rules_error: Option<TaskRuleError>,
}

#[derive(Serialize)]
pub struct NextTaskWithRules<'a> {
    pub project: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<&'a str>,
    #[serde(skip_serializing_if = "<[&str]>::is_empty")]
    pub labels: &'a [&'a str],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
    #[serde(flatten)]
    pub rules: TaskRuleBaseline<'a>,
}

/// A task annotation. Progress on active work requires the current lease.
#[derive(Serialize)]
pub struct TaskNote<'a> {
    pub project: &'a str,
    pub task_id: &'a str,
    pub claim_token: Option<&'a str>,
    pub lease_generation: Option<u64>,
    pub kind: TaskNoteKind,
    pub body: &'a str,
}

/// Public task annotation categories understood by the Hub.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskNoteKind {
    Progress,
    Decision,
    Question,
    Review,
}

/// A voluntary release, or an Owner release of an inspected version and generation.
#[derive(Serialize)]
pub struct TaskRelease<'a> {
    pub project: &'a str,
    pub task_id: &'a str,
    pub claim_token: Option<&'a str>,
    pub lease_generation: Option<u64>,
    pub expected_version: Option<u64>,
    pub request_id: &'a str,
    pub reason: &'a str,
}

impl HubClient {
    /// Reports current claims and rule versions for this Agent.
    pub async fn identity_report(&self) -> Result<IdentityReport, Error> {
        self.get(&["whoami"]).await
    }

    /// Reuse the same request ID and metadata to recover the first receipt.
    pub async fn identify_with_request_id(
        &self,
        machine: &str,
        model: &str,
        request_id: &str,
    ) -> Result<PresenceReport, Error> {
        self.post(
            &["whoami"],
            &serde_json::json!({ "machine": machine, "model": model, "request_id": request_id }),
        )
        .await
    }

    /// Claims the next task matching every label, subject to the project policy.
    pub async fn next_task_matching(
        &self,
        project: &str,
        change: Option<&str>,
        labels: &[&str],
    ) -> Result<Option<Claim>, Error> {
        self.post(
            &["tasks", "next"],
            &serde_json::json!({"project": project, "change": change, "labels": labels}),
        )
        .await
    }

    /// Renews the current lease and records optional progress.
    pub async fn heartbeat_progress(&self, input: &LeaseProgress<'_>) -> Result<TaskDetail, Error> {
        self.post(&["tasks", "heartbeat"], input).await
    }

    /// Claims work and checks the supplied rules baseline for the selected task.
    pub async fn next_task_with_rules(
        &self,
        input: &NextTaskWithRules<'_>,
    ) -> Result<Option<TaskWithRuleNotice<Claim>>, Error> {
        self.post(&["tasks", "next"], input).await
    }

    /// Renews a lease and checks the latest effective rules for the same task.
    pub async fn heartbeat_with_rules(
        &self,
        progress: &LeaseProgress<'_>,
        rules: &TaskRuleBaseline<'_>,
    ) -> Result<TaskWithRuleNotice<TaskDetail>, Error> {
        self.send_heartbeat(progress, Some(rules), None).await
    }

    /// Renews a lease once with a caller-supplied request ID.
    pub async fn heartbeat_with_request_id(
        &self,
        progress: &LeaseProgress<'_>,
        rules: Option<&TaskRuleBaseline<'_>>,
        request_id: &str,
    ) -> Result<TaskWithRuleNotice<TaskDetail>, Error> {
        self.send_heartbeat(progress, rules, Some(request_id)).await
    }

    async fn send_heartbeat(
        &self,
        progress: &LeaseProgress<'_>,
        rules: Option<&TaskRuleBaseline<'_>>,
        request_id: Option<&str>,
    ) -> Result<TaskWithRuleNotice<TaskDetail>, Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            #[serde(flatten)]
            progress: &'a LeaseProgress<'a>,
            #[serde(flatten, skip_serializing_if = "Option::is_none")]
            rules: Option<&'a TaskRuleBaseline<'a>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        self.post(
            &["tasks", "heartbeat"],
            &Input {
                progress,
                rules,
                request_id,
            },
        )
        .await
    }

    /// Annotates a task and renews the caller's lease when applicable.
    pub async fn add_task_note(&self, input: &TaskNote<'_>) -> Result<TaskDetail, Error> {
        self.post(&["tasks", "notes"], input).await
    }

    /// Annotates a task with a stable request ID for retry after a lost response.
    pub async fn add_task_note_with_request_id(
        &self,
        input: &TaskNote<'_>,
        request_id: &str,
    ) -> Result<TaskDetail, Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            #[serde(flatten)]
            note: &'a TaskNote<'a>,
            request_id: &'a str,
        }
        self.post(
            &["tasks", "notes"],
            &Input {
                note: input,
                request_id,
            },
        )
        .await
    }

    /// Obtains a short-lived, authenticated ticket for the inspected lease.
    pub async fn prepare_task_resume(
        &self,
        project: &str,
        task_id: &str,
        lease_generation: u64,
    ) -> Result<RecoveryCredential, Error> {
        self.prepare_recovery(project, task_id, lease_generation, None)
            .await
    }

    /// Prepares a recovery ticket with a stable request identifier.
    pub async fn prepare_task_resume_with_request_id(
        &self,
        project: &str,
        task_id: &str,
        lease_generation: u64,
        request_id: &str,
    ) -> Result<RecoveryCredential, Error> {
        self.prepare_recovery(project, task_id, lease_generation, Some(request_id))
            .await
    }

    async fn prepare_recovery(
        &self,
        project: &str,
        task_id: &str,
        lease_generation: u64,
        request_id: Option<&str>,
    ) -> Result<RecoveryCredential, Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            project: &'a str,
            task_id: &'a str,
            lease_generation: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        self.post(
            &["tasks", "resume", "prepare"],
            &Input {
                project,
                task_id,
                lease_generation,
                request_id,
            },
        )
        .await
    }

    /// Consumes or retries the ticket and returns the new generation.
    pub async fn resume_task(
        &self,
        project: &str,
        task_id: &str,
        recovery_token: &str,
    ) -> Result<Claim, Error> {
        self.post(
            &["tasks", "resume"],
            &serde_json::json!({"project": project, "task_id": task_id, "recovery_token": recovery_token}),
        ).await
    }

    /// Releases one lease using a stable request ID.
    pub async fn release_task(&self, input: &TaskRelease<'_>) -> Result<TaskDetail, Error> {
        self.post(&["tasks", "release"], input).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

    #[tokio::test]
    async fn renews_the_lease_with_a_rule_baseline_and_reads_the_notice() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":4,"priority":0,"notes":[],"rules_target":"cursor","rules_digest":"new","rules_changed":true}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /mantis/api/hub/v1/tasks/heartbeat HTTP/1.1");
                let payload: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(payload["claim_token"], "fixture-claim");
                assert_eq!(payload["lease_generation"], 5);
                assert_eq!(payload["rules_target"], "cursor");
                assert_eq!(payload["known_rules_digest"], "old");
            },
        );
        let client = HubClient::new(&format!("{base}/mantis"), "worker-fixture").unwrap();
        let progress = LeaseProgress {
            lease: Lease {
                project: "demo",
                task_id: "t_2",
                claim_token: "fixture-claim",
            },
            lease_generation: Some(5),
            progress: "Checked the current revision",
            machine: None,
            model: None,
        };
        let rules = TaskRuleBaseline {
            rules_target: RuleTarget::Cursor,
            known_rules_digest: Some("old"),
        };
        let response = client
            .heartbeat_with_rules(&progress, &rules)
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(response.task.task.id, "t_2");
        assert_eq!(response.rules_target, Some(RuleTarget::Cursor));
        assert_eq!(response.rules_digest.as_deref(), Some("new"));
        assert_eq!(response.rules_changed, Some(true));
    }

    #[tokio::test]
    async fn note_retry_uses_the_original_request_id_on_the_wire() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":4,"priority":0,"notes":[]}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/tasks/notes HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({
                        "project": "demo", "task_id": "t_2", "claim_token": "fixture-claim",
                        "lease_generation": 5, "kind": "progress", "body": "Checked the revision",
                        "request_id": "note-fixture-01"
                    })
                );
            },
        );
        let client = HubClient::new(&base, "worker-fixture").unwrap();
        let note = TaskNote {
            project: "demo",
            task_id: "t_2",
            claim_token: Some("fixture-claim"),
            lease_generation: Some(5),
            kind: TaskNoteKind::Progress,
            body: "Checked the revision",
        };
        client
            .add_task_note_with_request_id(&note, "note-fixture-01")
            .await
            .unwrap();
        server.join().unwrap();
    }

    #[tokio::test]
    async fn checkpoint_retry_keeps_the_request_and_lease_generation() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":4,"priority":0,"notes":[]}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/tasks/snapshot HTTP/1.1");
                let payload: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(payload["project"], "demo");
                assert_eq!(payload["task_id"], "t_2");
                assert_eq!(payload["claim_token"], "fixture-claim");
                assert_eq!(payload["lease_generation"], 5);
                assert_eq!(payload["snapshot"]["next_step"], "Check tests");
                assert_eq!(payload["request_id"], "snapshot-fixture");
            },
        );
        let client = HubClient::new(&base, "worker-fixture").unwrap();
        let snapshot = crate::Snapshot {
            next_step: "Check tests".into(),
            ..Default::default()
        };
        client
            .save_snapshot_with_request_id(
                Lease {
                    project: "demo",
                    task_id: "t_2",
                    claim_token: "fixture-claim",
                },
                5,
                &snapshot,
                "snapshot-fixture",
            )
            .await
            .unwrap();
        server.join().unwrap();
    }

    #[tokio::test]
    async fn identity_update_sends_stable_request_and_decodes_its_receipt() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"agent_id":"agent","name":"Fixture","owner":false,"presence_receipt":{"request_id":"presence-fixture","machine":"workstation","reported_at":"2026-12-06T00:00:00Z"}}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/whoami HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"request_id":"presence-fixture","machine":"workstation","model":""}),
                );
            },
        );
        let client = HubClient::new(&base, "worker-fixture").unwrap();
        let response = client
            .identify_with_request_id("workstation", "", "presence-fixture")
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(response.report.identity.agent_id, "agent");
        assert_eq!(
            response.presence_receipt.machine.as_deref(),
            Some("workstation")
        );
    }

    #[tokio::test]
    async fn heartbeat_retry_keeps_the_id_and_optional_rule_baseline() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":4,"priority":0,"notes":[],"rules_target":"codex"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/tasks/heartbeat HTTP/1.1");
                let payload: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(payload["request_id"], "same-heartbeat");
                assert_eq!(payload["lease_generation"], 5);
                assert_eq!(payload["progress"], "Working");
                assert!(payload.get("rules_target").is_none());
            },
        );
        let client = HubClient::new(&base, "worker-fixture").unwrap();
        let progress = LeaseProgress {
            lease: Lease {
                project: "demo",
                task_id: "t_2",
                claim_token: "fixture-claim",
            },
            lease_generation: Some(5),
            progress: "Working",
            machine: Some("fixture"),
            model: None,
        };
        let response = client
            .heartbeat_with_request_id(&progress, None, "same-heartbeat")
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(response.rules_target, Some(RuleTarget::Codex));
    }

    #[tokio::test]
    async fn prepares_recovery_with_a_stable_request_identifier() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"recovery_token":"fixture-ticket","expires_at":"2026-12-05T12:00:00Z"}"#,
            ),
            |line, _, body| {
                assert_eq!(
                    line,
                    "POST /mantis/api/hub/v1/tasks/resume/prepare HTTP/1.1"
                );
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"project": "demo", "task_id": "t_2", "lease_generation": 4, "request_id": "prepare-retry"}),
                );
            },
        );
        let client = HubClient::new(&format!("{base}/mantis"), "worker-fixture").unwrap();
        let ticket = client
            .prepare_task_resume_with_request_id("demo", "t_2", 4, "prepare-retry")
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(ticket.recovery_token, "fixture-ticket");
    }

    #[tokio::test]
    async fn recovers_exact_lease_and_preserves_the_attempt() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":4,"priority":0,"notes":[],"lease_generation":5,"claim_token":"fixture-claim"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /mantis/api/hub/v1/tasks/resume HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"project": "demo", "task_id": "t_2", "recovery_token": "fixture-ticket"}),
                );
            },
        );
        let client = HubClient::new(&format!("{base}/mantis"), "worker-fixture").unwrap();
        let claim = client
            .resume_task("demo", "t_2", "fixture-ticket")
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(claim.detail.task.attempt, 4);
        assert_eq!(claim.lease_generation(), Some(5));
        assert_eq!(claim.lease().claim_token, "fixture-claim");
    }
}
