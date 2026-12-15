use mantis_sdk::checklists::ChecklistWriteback;
use mantis_sdk::credentials::{
    CredentialChannel, CredentialPermission, CredentialState, ProjectGrantDraft,
    ResourceCredentialDraft,
};
use mantis_sdk::documents::{DocumentRef, DocumentScope, DocumentWrite};
use mantis_sdk::execution::RunHistoryFilters;
use mantis_sdk::memory::{
    MemoryDelete, MemoryFileDecision, MemoryFileResolution, MemoryFileResolutionState,
    MemoryFileSync, MemoryFileSyncState, MemoryKey, MemoryRef, MemoryScope,
};
use mantis_sdk::platform::{DispatchRequest, PlatformClient};
use mantis_sdk::project_rules::{
    LegacyRuleBinding, LegacyRuleWrite, RuleDraftBlock, RuleDraftEdit, RuleSetCreation,
};
use mantis_sdk::task_commands::{TaskCreation, TaskDraft};
use mantis_sdk::{Error, HubClient, MemoryQuery, SaveMemory};
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::time::Duration;

fn setting(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("missing {name} for Mantis HTTP contract test"))
}

fn fault(error: Error, expected_status: u16, expected_code: &str) {
    match error {
        Error::Api { status, code, .. } => {
            assert_eq!(status, expected_status);
            assert_eq!(code, expected_code);
        }
        other => panic!("expected HTTP {expected_status} with code {expected_code}, got {other}"),
    }
}

#[tokio::test]
#[ignore = "requires a reviewed task in an isolated live Hub and its test checklist"]
async fn rust_checklist_writeback_replays_on_a_live_hub() {
    let hub = HubClient::new(
        &setting("MANTIS_WIRE_HUB_URL"),
        setting("MANTIS_WIRE_OWNER_TOKEN"),
    )
    .unwrap();
    let project = setting("MANTIS_WIRE_WRITEBACK_PROJECT");
    let change = setting("MANTIS_WIRE_WRITEBACK_CHANGE");
    let file = setting("MANTIS_WIRE_WRITEBACK_FILE");
    let pending = hub
        .pending_checklist_writeback(&project, &change)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].task_id, setting("MANTIS_WIRE_WRITEBACK_TASK"));
    assert_eq!(pending[0].key, "1.1");
    assert!(
        pending[0]
            .submission_revision
            .is_some_and(|value| value > 0)
    );
    let source = pending[0]
        .source
        .as_ref()
        .expect("repository source must be bound");
    let original = fs::read_to_string(&file).unwrap();
    assert_eq!(original.matches("- [ ] 1.1 ").count(), 1);
    assert_eq!(
        format!("{:x}", Sha256::digest(original.as_bytes())),
        source.source_sha256
    );
    let updated = original.replacen("- [ ] 1.1 ", "- [x] 1.1 ", 1);
    fs::write(&file, &updated).unwrap();
    let checksum = format!("{:x}", Sha256::digest(updated.as_bytes()));
    let confirmation = format!("sdk-writeback-{}", &checksum[..24]);
    let report = ChecklistWriteback {
        project: &project,
        change: &change,
        tasks: &pending,
        confirmation_id: &confirmation,
        file_sha256: &checksum,
        repository_id: Some(&source.repository_id),
        source_path: Some(&source.path),
        mismatches: None,
    };
    for _ in 0..2 {
        let receipt = hub.report_checklist_writeback(&report).await.unwrap();
        assert_eq!(
            (receipt.acknowledged, receipt.confirmation_id.as_str()),
            (1, confirmation.as_str())
        );
    }
    assert!(
        hub.pending_checklist_writeback(&project, &change)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "requires an isolated live Hub"]
async fn rust_exact_claim_replays_on_a_live_hub() {
    let base = setting("MANTIS_WIRE_HUB_URL");
    let project = "rust-receipt-fixture";
    let owner = HubClient::new(&base, setting("MANTIS_WIRE_OWNER_TOKEN")).unwrap();
    owner
        .create_project(project, "done", Some("rust-receipt-project"))
        .await
        .unwrap();
    let task = owner
        .create_task(
            &TaskCreation {
                project: project,
                change: None,
                request_id: "rust-receipt-task",
            },
            &TaskDraft {
                title: "Verify Rust claim receipts",
                ..TaskDraft::default()
            },
        )
        .await
        .unwrap();
    let agent = owner
        .create_agent(
            project,
            "Rust receipt worker",
            "write",
            Some("rust-receipt-worker"),
        )
        .await
        .unwrap();
    let worker = HubClient::new(&base, agent.token).unwrap();
    let start = owner.events(project, 0).await.unwrap().next_cursor;
    let first = worker
        .claim_task_with_request_id(project, &task.task.id, "rust-claim")
        .await
        .unwrap();
    let replayed = worker
        .claim_task_with_request_id(project, &task.task.id, "rust-claim")
        .await
        .unwrap();
    assert_eq!(first.lease().claim_token, replayed.lease().claim_token);
    assert!(first.lease_generation().is_some());
    assert_eq!(first.lease_generation(), replayed.lease_generation());
    let page = owner.events(project, start).await.unwrap();
    assert_eq!(
        page.items
            .iter()
            .filter(|event| event.kind == "task_claimed"
                && event.task_id.as_deref() == Some(&task.task.id))
            .count(),
        1
    );
}

#[tokio::test]
#[ignore = "requires isolated live Hub, execution platform, and Runner fixtures"]
async fn rust_client_matches_the_live_mantis_http_contract() {
    let hub_url = setting("MANTIS_WIRE_HUB_URL");
    let hub_project = setting("MANTIS_WIRE_HUB_PROJECT");
    let hub = HubClient::new(&hub_url, setting("MANTIS_WIRE_READER_TOKEN")).unwrap();
    let page = hub.events(&hub_project, 0).await.unwrap();
    assert!(!page.items.is_empty());
    assert!(page.next_cursor > 0);
    let next = hub.events(&hub_project, page.next_cursor).await.unwrap();
    assert!(next.items.is_empty());
    assert_eq!(next.next_cursor, page.next_cursor);

    let outsider = HubClient::new(&hub_url, setting("MANTIS_WIRE_OUTSIDER_TOKEN")).unwrap();
    fault(
        outsider.events(&hub_project, 0).await.unwrap_err(),
        403,
        "FORBIDDEN",
    );
    let expired = HubClient::new(&hub_url, setting("MANTIS_WIRE_EXPIRED_TOKEN")).unwrap();
    fault(expired.whoami().await.unwrap_err(), 401, "UNAUTHORIZED");

    let owner = HubClient::new(&hub_url, setting("MANTIS_WIRE_OWNER_TOKEN")).unwrap();
    assert!(owner.capabilities().await.unwrap().credential_channels);
    let legacy_write = LegacyRuleWrite {
        slug: "rust-literal-rule",
        body: "Use the literal rule.",
        request_id: Some("rust-legacy-publish"),
    };
    let literal = owner.publish_legacy_rule(&legacy_write).await.unwrap();
    let pin = LegacyRuleBinding {
        project: hub_project.clone(),
        slug: literal.slug.clone(),
        version: Some(literal.version),
        priority: 0,
    };
    let original_pin = owner
        .bind_legacy_rule(&pin, Some("rust-legacy-pin"))
        .await
        .unwrap();
    let follow = LegacyRuleBinding {
        version: None,
        ..pin.clone()
    };
    owner.bind_legacy_rule(&follow, None).await.unwrap();
    assert_eq!(
        owner.publish_legacy_rule(&legacy_write).await.unwrap(),
        literal
    );
    assert_eq!(
        owner
            .bind_legacy_rule(&pin, Some("rust-legacy-pin"))
            .await
            .unwrap(),
        original_pin
    );
    fault(
        owner
            .bind_legacy_rule(&follow, Some("rust-legacy-pin"))
            .await
            .unwrap_err(),
        409,
        "CONFLICT",
    );
    let creation = RuleSetCreation {
        slug: "rust-sdk-rules",
        name: "Rust SDK rules",
        global: false,
        default_vars: None,
        request_id: Some("rust-rule-create"),
    };
    let rule_set = owner.create_rule_set(&creation).await.unwrap();
    assert_eq!(owner.create_rule_set(&creation).await.unwrap(), rule_set);
    let draft_block = RuleDraftBlock {
        rule_set: rule_set.slug,
        logical_path: "AGENTS.md".into(),
        target: "all".into(),
        merge_mode: "append".into(),
        body: "Review the Rust SDK contract.".into(),
        applies_to_labels: Vec::new(),
        apply_mode: None,
        globs: Vec::new(),
        description: None,
    };
    let edit = RuleDraftEdit {
        block: &draft_block,
        expected_version: 0,
        template: None,
        request_id: Some("rust-rule-draft"),
    };
    let original = owner.put_rule_file(&edit).await.unwrap();
    assert_eq!(original.version, 1);
    assert_eq!(owner.put_rule_file(&edit).await.unwrap(), original);
    let changed_block = RuleDraftBlock {
        body: "Changed draft".into(),
        ..draft_block.clone()
    };
    let changed = RuleDraftEdit {
        block: &changed_block,
        ..edit
    };
    fault(
        owner.put_rule_file(&changed).await.unwrap_err(),
        409,
        "CONFLICT",
    );
    let participant = hub.whoami().await.unwrap();
    let scope = DocumentScope {
        project: &hub_project,
        change: None,
        task_id: None,
    };
    let manual = DocumentWrite {
        scope,
        name: "rust-manual.md",
        media_type: Some("text/markdown"),
        content: "U0RLIGRvY3VtZW50",
        claim_token: None,
    };
    assert_eq!(owner.put_document(&manual).await.unwrap().version, 1);
    assert_eq!(owner.put_document(&manual).await.unwrap().version, 2);
    let permissions = [CredentialPermission {
        resource: "document".into(),
        resource_id: "project/rust-manual.md/versions/1".into(),
        action: "read".into(),
        channel: CredentialChannel::Rest,
    }];
    let pinned = owner
        .issue_agent_resource_credential(
            &participant.agent_id,
            &ResourceCredentialDraft {
                label: "Versioned Rust document",
                lifetime_seconds: None,
                channel: None,
                project: None,
                permissions: &permissions,
            },
        )
        .await
        .unwrap();
    let doc_reader = HubClient::new(&hub_url, pinned.token).unwrap();
    let reference = DocumentRef {
        scope,
        name: manual.name,
        version: Some(1),
    };
    assert_eq!(
        doc_reader.document(&reference).await.unwrap().content,
        manual.content
    );
    let latest = DocumentRef {
        version: None,
        ..reference
    };
    fault(
        doc_reader
            .document(&latest)
            .await
            .err()
            .expect("latest document should be denied"),
        403,
        "FORBIDDEN",
    );
    owner
        .revoke_agent_credential(&participant.agent_id, &pinned.token_id)
        .await
        .unwrap();
    let memory_key = MemoryKey {
        project: &hub_project,
        key: "sdk/rust/pinned",
        scope: Some(MemoryScope::Project),
        task_id: None,
        owner: None,
    };
    for (previous, body) in [(0, "Rust revision 1"), (1, "Rust revision 2")] {
        assert_eq!(
            owner
                .save_memory(&SaveMemory {
                    query: MemoryQuery {
                        project: &hub_project,
                        scope: Some("project"),
                        task_id: None,
                        key: Some(memory_key.key),
                        text: None
                    },
                    body,
                    expected_version: Some(previous),
                    claim_token: None,
                })
                .await
                .unwrap()
                .version,
            previous + 1,
        );
    }
    let permission = CredentialPermission {
        resource: "memory".into(),
        resource_id: format!("project:{}:version:1", memory_key.key),
        action: "read".into(),
        channel: CredentialChannel::Rest,
    };
    let pinned_memory = owner
        .issue_agent_resource_credential(
            &participant.agent_id,
            &ResourceCredentialDraft {
                label: "Versioned Rust memory",
                lifetime_seconds: Some(600),
                channel: Some(CredentialChannel::Rest),
                project: Some(&hub_project),
                permissions: &[permission],
            },
        )
        .await
        .unwrap();
    let memory_reader = HubClient::new(&hub_url, pinned_memory.token).unwrap();
    let pinned_ref = MemoryRef {
        key: memory_key,
        version: Some(1),
    };
    assert_eq!(
        memory_reader.memory(&pinned_ref).await.unwrap().body,
        "Rust revision 1"
    );
    for version in [None, Some(2)] {
        fault(
            memory_reader
                .memory(&MemoryRef {
                    key: memory_key,
                    version,
                })
                .await
                .unwrap_err(),
            403,
            "FORBIDDEN",
        );
    }
    let remove = MemoryDelete {
        key: memory_key,
        expected_version: 2,
        request_id: "rust-sdk-remove-memory",
        claim_token: None,
        lease_generation: None,
    };
    let receipt = owner.delete_memory(&remove).await.unwrap();
    assert_eq!(receipt.deleted_through_version, 2);
    assert_eq!(owner.delete_memory(&remove).await.unwrap(), receipt);
    fault(
        memory_reader.memory(&pinned_ref).await.unwrap_err(),
        404,
        "NOT_FOUND",
    );

    let issued = owner
        .issue_agent_credential_for_channel(
            &participant.agent_id,
            "Rust SDK",
            Some(600),
            CredentialChannel::Rest,
        )
        .await
        .unwrap();
    assert_eq!(issued.identity.agent_id, participant.agent_id);
    assert_eq!(issued.channel, Some(CredentialChannel::Rest));
    let sibling = HubClient::new(&hub_url, issued.token).unwrap();
    assert_eq!(
        sibling.whoami().await.unwrap().agent_id,
        participant.agent_id
    );
    let records = owner
        .agent_credentials(&participant.agent_id, None)
        .await
        .unwrap();
    assert!(
        records
            .items
            .iter()
            .any(|record| record.token_id == issued.token_id
                && record.state == CredentialState::Active
                && record.last_used_at.is_some())
    );
    owner
        .revoke_agent_credential(&participant.agent_id, &issued.token_id)
        .await
        .unwrap();
    fault(sibling.whoami().await.unwrap_err(), 401, "UNAUTHORIZED");
    assert_eq!(hub.whoami().await.unwrap().agent_id, participant.agent_id);

    let task_id = hub.tasks(&hub_project).await.unwrap().remove(0).id;
    let permissions = [CredentialPermission {
        resource: "task".into(),
        resource_id: task_id.clone(),
        action: "read".into(),
        channel: CredentialChannel::Rest,
    }];
    let exact = owner
        .issue_agent_resource_credential(
            &participant.agent_id,
            &ResourceCredentialDraft {
                label: "Exact Rust task",
                lifetime_seconds: Some(600),
                channel: None,
                project: None,
                permissions: &permissions,
            },
        )
        .await
        .unwrap();
    let exact_reader = HubClient::new(&hub_url, exact.token).unwrap();
    assert_eq!(
        exact_reader
            .task(&hub_project, &task_id)
            .await
            .unwrap()
            .task
            .id,
        task_id
    );
    fault(
        exact_reader.tasks(&hub_project).await.unwrap_err(),
        403,
        "FORBIDDEN",
    );
    let list = owner
        .agent_credentials(&participant.agent_id, None)
        .await
        .unwrap();
    assert_eq!(
        list.items
            .iter()
            .find(|item| item.token_id == exact.token_id)
            .unwrap()
            .permissions,
        permissions
    );
    owner
        .revoke_agent_credential(&participant.agent_id, &exact.token_id)
        .await
        .unwrap();
    fault(
        exact_reader.task(&hub_project, &task_id).await.unwrap_err(),
        401,
        "UNAUTHORIZED",
    );

    let secondary = outsider.whoami().await.unwrap().project.unwrap();
    let grants = owner
        .agent_project_grants(&participant.agent_id)
        .await
        .unwrap();
    let prior = grants.items.iter().find(|grant| grant.project == secondary);
    let grant = owner
        .put_agent_project_grant(
            &participant.agent_id,
            &secondary,
            &ProjectGrantDraft {
                scope: "read",
                reviewer: true,
                expected_version: prior.map_or(0, |grant| grant.version),
            },
        )
        .await
        .unwrap();
    assert!(grant.enabled && grant.reviewer);
    let issued = owner
        .issue_agent_credential_for_project(
            &participant.agent_id,
            &secondary,
            "Rust SDK reviewer",
            Some(600),
            None,
        )
        .await
        .unwrap();
    let reviewer = HubClient::new(&hub_url, issued.token).unwrap();
    assert_eq!(
        reviewer.whoami().await.unwrap().project.as_deref(),
        Some(secondary.as_str())
    );
    fault(
        reviewer.events(&hub_project, 0).await.unwrap_err(),
        403,
        "FORBIDDEN",
    );
    let removed = owner
        .revoke_agent_project_grant(&participant.agent_id, &secondary, grant.version)
        .await
        .unwrap();
    assert!(!removed.enabled);
    fault(reviewer.whoami().await.unwrap_err(), 401, "UNAUTHORIZED");
    assert_eq!(hub.whoami().await.unwrap().agent_id, participant.agent_id);

    let platform = PlatformClient::new(
        &setting("MANTIS_WIRE_PLATFORM_URL"),
        setting("MANTIS_WIRE_PLATFORM_TOKEN"),
        setting("MANTIS_WIRE_PLATFORM_PROJECT"),
    )
    .unwrap();
    let key = setting("MANTIS_WIRE_EXISTING_KEY");
    let run = platform.lookup_dispatch(&key).await.unwrap();
    assert_eq!(run.id, setting("MANTIS_WIRE_EXISTING_RUN"));
    assert_eq!(run.status, "succeeded");
    assert_eq!(run.dispatch_settled, Some(true));
    let stored = platform.get_run(&run.id).await.unwrap();
    let artifact = stored
        .artifacts
        .iter()
        .find(|artifact| artifact.name == "result")
        .unwrap();
    let content = platform
        .artifact(&stored.id, &artifact.id)
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(content.contains("mantis-actual-terminal-runner-output"));
    let mut after = 0;
    let mut saw_worker_output = false;
    for _ in 0..64 {
        let page = platform
            .run_logs(
                &stored.id,
                RunHistoryFilters {
                    after: Some(after),
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(page.logs.len() <= 1);
        if let Some(log) = page.logs.first() {
            assert!(log.sequence > after);
            assert_eq!(page.next_after, Some(log.sequence));
            saw_worker_output |= log.body.contains("mantis-actual-terminal-runner-output");
            after = log.sequence;
        }
        if !page.has_more {
            break;
        }
    }
    assert!(saw_worker_output);
    let absent = platform
        .run_logs(
            &stored.id,
            RunHistoryFilters {
                node_id: Some("absent-from-wire-contract".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(absent.logs.is_empty());
    fault(
        platform
            .lookup_dispatch("d_absent_contract_case")
            .await
            .unwrap_err(),
        404,
        "dispatch_not_found",
    );

    let workflow = setting("MANTIS_WIRE_WORKFLOW");
    let runner = setting("MANTIS_WIRE_RUNNER");
    let request = DispatchRequest {
        dispatch_key: "d_rust_contract_replay",
        workflow_id: &workflow,
        runner_id: &runner,
        input: "fixed candidate revision for Rust contract",
    };
    fault(
        platform.dispatch(&request).await.unwrap_err(),
        502,
        "HTTP_ERROR",
    );
    let created = platform
        .lookup_dispatch(request.dispatch_key)
        .await
        .unwrap();
    let replay = platform.dispatch(&request).await.unwrap();
    assert_eq!(created.id, replay.id);
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let confirmed = platform
                .lookup_dispatch(request.dispatch_key)
                .await
                .unwrap();
            assert_eq!(confirmed.id, created.id);
            if confirmed.dispatch_settled == Some(true) {
                assert_eq!(confirmed.status, "succeeded");
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("the real Runner did not settle the SDK dispatch");
}

#[tokio::test]
#[ignore = "requires an isolated live Hub"]
async fn rust_workspace_sync_receipt_returns_original_head() {
    let base = setting("MANTIS_WIRE_HUB_URL");
    let project = "rust-workspace-receipt";
    let owner = HubClient::new(&base, setting("MANTIS_WIRE_OWNER_TOKEN")).unwrap();
    owner
        .create_project(project, "done", Some("rust-workspace-project"))
        .await
        .unwrap();
    let input = MemoryFileSync {
        project,
        machine: "shared",
        logical_path: "AGENTS.md",
        content: "修复 <script> & 👋\u{2028}line\u{2029}next\r\n\"",
        expected_version: 0,
        request_id: "rust-first-workspace",
    };
    let query = input.receipt_query().unwrap();
    assert!(
        owner
            .memory_file_sync_receipt(&query)
            .await
            .unwrap()
            .result
            .is_none()
    );
    let first = owner.sync_memory_file(&input).await.unwrap();
    assert_eq!(first.state, MemoryFileSyncState::Applied);
    assert_eq!(first.head.version, 1);
    let next = owner
        .sync_memory_file(&MemoryFileSync {
            content: "Later workspace contents",
            expected_version: 1,
            request_id: "rust-later-workspace",
            ..input
        })
        .await
        .unwrap();
    assert_eq!(next.head.version, 2);
    let before = owner.events(project, 0).await.unwrap().next_cursor;
    assert_eq!(
        owner.memory_file_sync_receipt(&query).await.unwrap().result,
        Some(first)
    );
    let mut changed = query.clone();
    changed.input_sha256 = "3".repeat(64);
    fault(
        owner.memory_file_sync_receipt(&changed).await.unwrap_err(),
        409,
        "CONFLICT",
    );
    let after = owner.events(project, before).await.unwrap();
    assert!(after.items.is_empty());
    assert_eq!(after.next_cursor, before);

    let candidate = owner
        .sync_memory_file(&MemoryFileSync {
            content: "Candidate for review",
            expected_version: 1,
            request_id: "rust-workspace-candidate",
            ..input
        })
        .await
        .unwrap();
    assert_eq!(candidate.state, MemoryFileSyncState::Conflict);
    let decision = MemoryFileResolution {
        project,
        conflict_id: candidate.conflict_id.as_deref().unwrap(),
        expected_version: 2,
        expected_deleted: false,
        request_id: input.request_id,
        decision: MemoryFileDecision::Merged {
            content: "合并 <checked> & 👋\u{2028}next\r\n\"",
        },
    };
    let receipt = decision.receipt_query().unwrap();
    let reviewed = owner.resolve_memory_file_conflict(&decision).await.unwrap();
    assert_eq!(reviewed.state, MemoryFileResolutionState::Resolved);
    assert_eq!(reviewed.head.version, 3);
    let later = owner
        .sync_memory_file(&MemoryFileSync {
            content: "Workspace changed after review",
            expected_version: 3,
            request_id: "rust-workspace-after-review",
            ..input
        })
        .await
        .unwrap();
    assert_eq!(later.head.version, 4);
    let before = owner.events(project, 0).await.unwrap().next_cursor;
    assert_eq!(
        owner
            .memory_file_resolution_receipt(&receipt)
            .await
            .unwrap()
            .result,
        Some(reviewed)
    );
    fault(
        owner
            .memory_file_resolution_receipt(&query)
            .await
            .unwrap_err(),
        409,
        "CONFLICT",
    );
    assert_eq!(
        owner.events(project, before).await.unwrap().next_cursor,
        before
    );
}
