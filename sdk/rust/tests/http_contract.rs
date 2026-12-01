use mantis_sdk::platform::{DispatchRequest, PlatformClient};
use mantis_sdk::{Error, HubClient};
use std::env;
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
