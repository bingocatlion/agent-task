// SPDX-License-Identifier: GPL-3.0-only

use super::{ExecutionRequest, NodeDecisionExpectation, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Deserializer, Serialize};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunActionInboxKind {
    ExecutionApproval,
    FailedRun,
}

impl RunActionInboxKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionApproval => "execution_approval",
            Self::FailedRun => "failed_run",
        }
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunActionInboxFilters {
    pub kind: Option<RunActionInboxKind>,
    pub limit: Option<u8>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunActionInboxItem {
    pub kind: RunActionInboxKind,
    pub project_id: String,
    pub run_id: String,
    pub failure_id: Option<String>,
    pub run_revision: u64,
    pub execution_generation: u64,
    pub node_id: Option<String>,
    pub expected: Option<NodeDecisionExpectation>,
    pub created_at: String,
    pub updated_at: String,
    pub summary: String,
    pub allowed_actions: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunActionInboxPage {
    #[serde(default, deserialize_with = "items_or_empty")]
    pub items: Vec<RunActionInboxItem>,
    pub next_cursor: String,
    pub page_count: usize,
    pub count_status: RunActionInboxCountStatus,
    pub total: Option<u64>,
    pub counts: Option<std::collections::BTreeMap<String, u64>>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunActionInboxCountStatus {
    Unavailable,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFailureReceipt {
    pub failure_id: String,
    pub acknowledged_at: String,
}

fn items_or_empty<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<RunActionInboxItem>, D::Error> {
    Ok(Option::<Vec<RunActionInboxItem>>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RunFailureAcknowledgement<'a> {
    project_id: &'a str,
    failure_id: &'a str,
    run_revision: u64,
    execution_generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    node_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected: Option<&'a NodeDecisionExpectation>,
}

impl RunActionInboxItem {
    fn acknowledgement(&self) -> Option<RunFailureAcknowledgement<'_>> {
        let failure_id = self.failure_id.as_deref()?;
        if self.kind != RunActionInboxKind::FailedRun
            || !self
                .allowed_actions
                .iter()
                .any(|action| action == "acknowledge_failure")
            || self.project_id.is_empty()
            || self.project_id.trim() != self.project_id
            || self.project_id.len() > 191
            || self.run_id.trim().is_empty()
            || failure_id.len() != 32
            || !failure_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return None;
        }
        let node_id = self.node_id.as_deref().filter(|node| !node.is_empty());
        let expected = self.expected.as_ref();
        match (node_id, expected) {
            (None, None) => {}
            (Some(id), Some(node))
                if id.len() <= 191
                    && node.status == "failed"
                    && node.attempt >= 0
                    && node.rework_count >= 0 => {}
            _ => return None,
        }
        Some(RunFailureAcknowledgement {
            project_id: &self.project_id,
            failure_id,
            run_revision: self.run_revision,
            execution_generation: self.execution_generation,
            node_id,
            expected,
        })
    }

    /// Whether this source item carries the authority and identity for a confirmation.
    pub fn can_acknowledge_failure(&self) -> bool {
        self.acknowledgement().is_some()
    }
}

pub(super) fn inbox_request(
    base: &Url,
    project: &str,
    filters: &RunActionInboxFilters,
) -> Result<ExecutionRequest, Error> {
    if project.trim().is_empty() || filters.limit.is_some_and(|limit| !(1..=8).contains(&limit)) {
        return Err(Error::Configuration(
            "invalid execution action inbox project or limit",
        ));
    }
    let mut request = read_request(
        Operation::ListRunActionInbox,
        base,
        &[],
        "application/json",
        false,
    )?;
    request.no_store = true;
    let mut query = request.url.query_pairs_mut();
    query.append_pair("projectId", project);
    if let Some(kind) = filters.kind {
        query.append_pair("kind", kind.as_str());
    }
    if let Some(limit) = filters.limit {
        query.append_pair("limit", &limit.to_string());
    }
    if let Some(cursor) = filters
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
    {
        query.append_pair("cursor", cursor);
    }
    drop(query);
    Ok(request)
}

pub(super) fn acknowledgement_request(
    base: &Url,
    item: &RunActionInboxItem,
) -> Result<ExecutionRequest, Error> {
    let identity = item.acknowledgement().ok_or(Error::Configuration(
        "execution inbox item cannot be acknowledged",
    ))?;
    let mut request = read_request(
        Operation::AcknowledgeRunFailure,
        base,
        &[&item.run_id],
        "application/json",
        false,
    )?;
    request.no_store = true;
    request.body = Some(encode_body(&identity)?);
    Ok(request)
}
