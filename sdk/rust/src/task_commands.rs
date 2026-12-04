//! Typed task editing commands for Hub schema versions with manual task support.

use super::{Error, HubClient, Task};
use serde::{Deserialize, Serialize};

/// Metadata returned by task creation, editing and the task detail endpoint.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TaskRecord {
    #[serde(flatten)]
    pub task: Task,
    pub version: u64,
    pub source: TaskSource,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub human_only: bool,
}

/// Records how the task acquired its identity and whether it can be written back.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TaskSource {
    OpenSpec,
    Manual,
}

/// Fields accepted when creating a task.
#[derive(Debug, Default, Serialize)]
pub struct TaskDraft<'a> {
    pub title: &'a str,
    pub description: &'a str,
    pub priority: i32,
    pub labels: &'a [&'a str],
    pub human_only: bool,
    pub depends_on: &'a [&'a str],
}

/// Project, optional plan, and stable request key shared by creation commands.
#[derive(Debug, Serialize)]
pub struct TaskCreation<'a> {
    pub project: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<&'a str>,
    pub request_id: &'a str,
}

/// One draft and its references to other new tasks.
#[derive(Debug, Serialize)]
pub struct BatchTask<'a> {
    #[serde(rename = "ref")]
    pub reference: &'a str,
    #[serde(flatten)]
    pub draft: TaskDraft<'a>,
    pub depends_on_refs: &'a [&'a str],
}

/// One stable reference-to-task mapping from an atomic batch.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct CreatedTask {
    #[serde(rename = "ref")]
    pub reference: String,
    pub task: TaskRecord,
}

#[derive(Deserialize)]
struct CreatedTasks {
    tasks: Vec<CreatedTask>,
}

/// The exact version of a task last inspected by the caller.
#[derive(Debug, Serialize)]
pub struct TaskEdit<'a> {
    pub project: &'a str,
    pub task_id: &'a str,
    pub expected_version: u64,
}

/// The workflow states available for manual Owner routing.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskQueueStatus {
    Todo,
    Blocked,
}

/// An optimistic edit. Omitted fields retain their previous values.
#[derive(Debug, Default, Serialize)]
pub struct TaskPatch<'a> {
    pub title: Option<&'a str>,
    pub description: Option<&'a str>,
    pub priority: Option<i32>,
    pub labels: Option<&'a [&'a str]>,
    pub status: Option<TaskQueueStatus>,
    pub human_only: Option<bool>,
}

impl HubClient {
    /// Reads task metadata and its edit version from a compatible Hub.
    pub async fn task_record(&self, project: &str, task_id: &str) -> Result<TaskRecord, Error> {
        self.get(&["projects", project, "tasks", task_id]).await
    }

    /// Creates one task and permits safe retries with the same creation key.
    pub async fn create_task(
        &self,
        scope: &TaskCreation<'_>,
        draft: &TaskDraft<'_>,
    ) -> Result<TaskRecord, Error> {
        #[derive(Serialize)]
        struct Request<'a, 'fields> {
            #[serde(flatten)]
            scope: &'a TaskCreation<'fields>,
            #[serde(flatten)]
            draft: &'a TaskDraft<'fields>,
        }
        self.post(&["tasks", "create"], &Request { scope, draft })
            .await
    }

    /// Creates an entire graph or leaves it unchanged on validation failure.
    pub async fn create_tasks(
        &self,
        scope: &TaskCreation<'_>,
        tasks: &[BatchTask<'_>],
    ) -> Result<Vec<CreatedTask>, Error> {
        #[derive(Serialize)]
        struct Request<'a, 'fields> {
            #[serde(flatten)]
            scope: &'a TaskCreation<'fields>,
            tasks: &'a [BatchTask<'fields>],
        }
        let created: CreatedTasks = self
            .post(&["tasks", "create-batch"], &Request { scope, tasks })
            .await?;
        Ok(created.tasks)
    }

    /// Applies metadata and Owner routing edits to a specific task version.
    pub async fn update_task(
        &self,
        edit: &TaskEdit<'_>,
        patch: &TaskPatch<'_>,
    ) -> Result<TaskRecord, Error> {
        #[derive(Serialize)]
        struct Request<'a, 'fields> {
            #[serde(flatten)]
            edit: &'a TaskEdit<'fields>,
            #[serde(flatten)]
            patch: &'a TaskPatch<'fields>,
        }
        self.post(&["tasks", "update"], &Request { edit, patch })
            .await
    }

    /// Links a prerequisite without replacing other edges.
    pub async fn add_task_dependency(
        &self,
        edit: &TaskEdit<'_>,
        prerequisite_id: &str,
    ) -> Result<TaskRecord, Error> {
        self.edit_task_dependency("add", edit, prerequisite_id)
            .await
    }

    /// Removes the chosen effective prerequisite.
    pub async fn remove_task_dependency(
        &self,
        edit: &TaskEdit<'_>,
        prerequisite_id: &str,
    ) -> Result<TaskRecord, Error> {
        self.edit_task_dependency("remove", edit, prerequisite_id)
            .await
    }

    async fn edit_task_dependency(
        &self,
        operation: &str,
        edit: &TaskEdit<'_>,
        prerequisite_id: &str,
    ) -> Result<TaskRecord, Error> {
        #[derive(Serialize)]
        struct Request<'a, 'fields> {
            #[serde(flatten)]
            edit: &'a TaskEdit<'fields>,
            prerequisite_id: &'fields str,
        }
        self.post(
            &["tasks", "dependencies", operation],
            &Request {
                edit,
                prerequisite_id,
            },
        )
        .await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

    #[tokio::test]
    async fn batch_uses_stable_ids_and_prerequisite_references() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"tasks":[{"ref":"first","task":{"id":"t_new","project":"demo","change":"","spec_key":"t_new","title":"Prepare","status":"todo","attempt":0,"priority":3,"source":"manual","version":1}}]}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/tasks/create-batch HTTP/1.1");
                let value: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(value["request_id"], "stable-batch");
                assert_eq!(value["project"], "demo");
                assert_eq!(value["tasks"][0]["ref"], "first");
                assert_eq!(value["tasks"][0]["priority"], 3);
                assert_eq!(
                    value["tasks"][1]["depends_on_refs"],
                    serde_json::json!(["first"])
                );
            },
        );
        let client = HubClient::new(&base, "fixture-token").unwrap();
        let created = client
            .create_tasks(
                &TaskCreation {
                    project: "demo",
                    change: None,
                    request_id: "stable-batch",
                },
                &[
                    BatchTask {
                        reference: "first",
                        draft: TaskDraft {
                            title: "Prepare",
                            priority: 3,
                            ..TaskDraft::default()
                        },
                        depends_on_refs: &[],
                    },
                    BatchTask {
                        reference: "second",
                        draft: TaskDraft {
                            title: "Execute",
                            ..TaskDraft::default()
                        },
                        depends_on_refs: &["first"],
                    },
                ],
            )
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(created[0].reference, "first");
        assert_eq!(created[0].task.version, 1);
        assert_eq!(created[0].task.source, TaskSource::Manual);
    }
}
