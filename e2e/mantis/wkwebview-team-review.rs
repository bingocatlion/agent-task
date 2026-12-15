// SPDX-License-Identifier: GPL-3.0-only
//! Acceptance-only DOM driver. The build helper attaches it to an isolated app bundle.
use crate::local_hub::LocalHub;
use serde_json::{Value, json};
use std::io::Read;
use std::path::Path;
use std::time::Duration;
use tauri::{AppHandle, Manager};

const CONTROLS: &str = include_str!("wkwebview-team-review.js");
const SCHEDULE_CONTROLS: &str = include_str!("wkwebview-project-scheduling.js");

pub fn start(app: &AppHandle) {
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        if std::env::var_os("MANTIS_PORTAL_NATIVE_SCHEDULE_FIXTURE").is_some() {
            let mut raw = String::new();
            let result = match std::io::stdin().take(16 * 1024).read_to_string(&mut raw) {
                Ok(_) => verify_project_schedule(&app, &raw).await,
                Err(_) => Err("could not read the isolated schedule fixture".into()),
            };
            match result {
                Ok(receipt) => {
                    println!("MANTIS_TAURI_PROJECT_SCHEDULE_PROOF {receipt}");
                    app.exit(0);
                }
                Err(stage) => {
                    eprintln!("Mantis WKWebView schedule acceptance: {stage}");
                    app.exit(1);
                }
            }
            return;
        }
        match verify(&app).await {
            Ok(()) => app.exit(0),
            Err(error) => {
                eprintln!("Mantis WKWebView acceptance: {error}");
                app.exit(1);
            }
        }
    });
}

async fn verify(app: &AppHandle) -> Result<(), String> {
    let fixture: Value = serde_json::from_str(
        &std::env::var("MANTIS_PORTAL_NATIVE_FIXTURE").map_err(|_| "missing test fixture")?,
    )
    .map_err(|_| "invalid test fixture")?;
    let offline = fixture["offline"].as_str().map(Path::new);
    let revoke = fixture["revoke"].as_str().map(Path::new);
    let local = if offline.is_some() {
        let project = fixture["project"]
            .as_str()
            .ok_or("missing fixture project")?;
        let hub = app.state::<LocalHub>().running()?;
        let origin = format!("http://{}/api/hub/v1", hub.address);
        hub.client
            .post(format!("{origin}/projects"))
            .bearer_auth(&hub.token)
            .json(&json!({ "id": project }))
            .send()
            .await
            .and_then(|response| response.error_for_status())
            .map_err(|error| error.to_string())?;
        let task: Value = hub.client.post(format!("{origin}/tasks/create")).bearer_auth(&hub.token)
            .json(&json!({ "project": project, "request_id": "local-team-isolation", "title": "Local project isolation proof" }))
            .send().await.and_then(|response| response.error_for_status())
            .map_err(|error| error.to_string())?.json().await.map_err(|error| error.to_string())?;
        let endpoint = format!(
            "{origin}/projects/{project}/tasks/{}",
            task["id"].as_str().ok_or("missing local task")?
        );
        Some((hub, endpoint, task))
    } else {
        None
    };
    let mut phases = Vec::new();
    if offline.is_some() {
        phases.push(("local-before", "main", "local-before"));
    }
    phases.extend([
        ("open-run", "main", "opened"),
        ("viewer", "team-portal", "viewer"),
    ]);
    if revoke.is_some() {
        phases.push(("viewer-revoked", "team-portal", "viewer-revoked"));
    }
    phases.push(("admin-ready", "team-portal", "admin-ready"));
    if offline.is_some() {
        phases.push(("local-return", "main", "local-return"));
    }
    phases.extend([
        ("open-other", "main", "opened"),
        ("isolated", "team-portal", "isolated"),
        ("open-return", "main", "opened"),
        ("restored", "team-portal", "restored"),
    ]);
    if offline.is_some() {
        phases.extend([
            ("offline", "team-portal", "offline"),
            ("reconnected", "team-portal", "reconnected"),
        ]);
    }
    if revoke.is_some() {
        phases.extend([
            ("expired", "team-portal", "expired"),
            ("renewed", "team-portal", "renewed"),
        ]);
    }
    phases.extend([
        ("approve", "team-portal", "approved"),
        ("desktop-logout", "team-portal", "signed-out"),
        ("desktop-dispatch", "team-portal", "desktop-dispatched"),
    ]);
    for (phase, label, expected) in phases {
        if phase == "expired" {
            let view = app.get_webview(label).ok_or("missing team WebView")?;
            let origin = tauri::Url::parse(fixture["base"].as_str().ok_or("missing team URL")?)
                .map_err(|error| error.to_string())?;
            let mut cookie = view
                .cookies()
                .map_err(|error| error.to_string())?
                .into_iter()
                .find(|cookie| {
                    cookie.name() == "agentflow_user"
                        && cookie.http_only() == Some(true)
                        && cookie.domain() == origin.host_str()
                        && cookie.path() == Some(origin.path())
                })
                .ok_or("the active team session must use an HttpOnly cookie")?;
            cookie.set_value(
                std::env::var("MANTIS_PORTAL_EXPIRED_COOKIE")
                    .map_err(|_| "missing expired test cookie")?,
            );
            view.set_cookie(cookie).map_err(|error| error.to_string())?;
        }
        let script = format!("({CONTROLS})({fixture}, {phase:?})");
        let completion = tokio::time::timeout(Duration::from_secs(35), async {
            loop {
                let team = app.get_webview("team-portal");
                if let Some(view) = team.as_ref()
                    && (app.windows().len() != 1 || view.window().label() != "main")
                {
                    return Err("team portal opened outside the main window".to_owned());
                }
                if expected == "opened" && team.is_some() {
                    break;
                }
                if let Some(view) = app.get_webview(label) {
                    let (send, mut receive) = tokio::sync::mpsc::channel(1);
                    view.eval_with_callback(&script, move |value| {
                        let _ = send.try_send(value);
                    })
                    .map_err(|error| error.to_string())?;
                    if let Ok(Some(value)) =
                        tokio::time::timeout(Duration::from_secs(1), receive.recv()).await
                        && value.trim_matches('"') == expected
                    {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            Ok(())
        })
        .await;
        match completion {
            Ok(result) => result?,
            Err(_) => {
                if let Some(view) = app.get_webview(label) {
                    let (send, mut receive) = tokio::sync::mpsc::channel(1);
                    let _ = view.eval_with_callback(
                        "JSON.stringify({ step: window.mantisAcceptanceStep, hash: location.hash, buttons: [...document.querySelectorAll('button')].map(button => button.textContent.trim()).filter(Boolean).slice(-25), alerts: [...document.querySelectorAll('[role=alert]')].map(alert => alert.textContent.trim()) })",
                        move |snapshot| { let _ = send.try_send(snapshot); },
                    );
                    if let Ok(Some(snapshot)) =
                        tokio::time::timeout(Duration::from_secs(2), receive.recv()).await
                    {
                        eprintln!("WKWebView controls: {snapshot}");
                    }
                }
                return Err(format!("timed out during {phase}"));
            }
        }
        eprintln!("Mantis WKWebView acceptance: {phase} verified");
        if phase == "viewer" {
            if let Some(marker) = revoke {
                std::fs::write(marker, b"").map_err(|error| error.to_string())?;
            }
        }
        if let Some(flag) = offline {
            if phase == "restored" {
                std::fs::write(flag, b"").map_err(|error| error.to_string())?;
            }
            if phase == "offline" {
                std::fs::remove_file(flag).map_err(|error| error.to_string())?;
            }
        }
        if matches!(phase, "admin-ready" | "isolated") {
            crate::team::menu_event(app, "mantis-return-local");
            let returned = async {
                while app.get_webview("team-portal").is_some() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), returned)
                .await
                .map_err(|_| "return-to-local menu did not close the team view")?;
        }
    }
    if let Some((hub, endpoint, original)) = local {
        let recovered: Value = hub
            .client
            .get(endpoint)
            .bearer_auth(&hub.token)
            .send()
            .await
            .and_then(|response| response.error_for_status())
            .map_err(|error| error.to_string())?
            .json()
            .await
            .map_err(|error| error.to_string())?;
        if original["status"] != recovered["status"]
            || original["attempt"] != recovered["attempt"]
            || recovered["title"] != "Local project isolation proof"
        {
            return Err("the team run changed the local task".into());
        }
    }
    Ok(())
}

async fn verify_project_schedule(app: &AppHandle, raw: &str) -> Result<Value, String> {
    let mut fixture: Value = serde_json::from_str(raw).map_err(|_| "invalid schedule fixture")?;
    let launch = json!({ "runLink": fixture["pageURL"] });
    let script = format!(r#"({CONTROLS})({launch}, "open-run")"#);
    tokio::time::timeout(Duration::from_secs(24), async {
        loop {
            if let Some(team) = app.get_webview("team-portal") {
                if app.windows().len() != 1 || team.window().label() != "main" {
                    return Err("team WebView opened outside the main Tauri window");
                }
                return Ok(());
            }
            if let Some(main) = app.get_webview("main") {
                main.eval(&script)
                    .map_err(|_| "could not use the team opener")?;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .map_err(|_| "opening the team window timed out")??;

    // Pass only the active account into the real WebView and remove its
    // credentials before changing phases. No page or JS values are logged.
    let viewer = fixture["viewer"].take();
    let owner = fixture["owner"].take();
    fixture["account"] = owner;
    let saved = poll_project_schedule(app, &fixture, "owner", &Value::Null, 34).await?;
    fixture["account"] = Value::Null;
    poll_project_schedule(app, &fixture, "logout", &saved, 15).await?;
    fixture["account"] = viewer;
    poll_project_schedule(app, &fixture, "viewer", &saved, 40).await
}

async fn poll_project_schedule(
    app: &AppHandle,
    fixture: &Value,
    phase: &str,
    saved: &Value,
    seconds: u64,
) -> Result<Value, String> {
    let script = format!("({SCHEDULE_CONTROLS})({fixture}, {phase:?}, {saved})");
    let view = app
        .get_webview("team-portal")
        .ok_or("team WebView is missing")?;
    let mut callbacks = 0;
    let mut last_observation = None;
    let outcome = tokio::time::timeout(Duration::from_secs(seconds), async {
        loop {
            let (send, mut receive) = tokio::sync::mpsc::channel(1);
            view.eval_with_callback(&script, move |value| {
                let _ = send.try_send(value);
            })
            .map_err(|_| format!("could not evaluate the {phase} phase"))?;
            if let Ok(Some(value)) =
                tokio::time::timeout(Duration::from_secs(1), receive.recv()).await
            {
                callbacks += 1;
                let payload = serde_json::from_str::<String>(&value).unwrap_or(value);
                if let Ok(receipt) = serde_json::from_str::<Value>(&payload)
                    && receipt.is_object()
                {
                    if receipt.get("awaiting").is_some() {
                        let stage = match receipt["awaiting"].as_str() {
                            Some(
                                stage @ ("team URL"
                                | "team login"
                                | "team session"
                                | "schedule route"
                                | "schedule page"
                                | "session WASM and bootstrap"
                                | "schedule editor"
                                | "schedule inputs"
                                | "schedule selectors"
                                | "published LOOP selector"
                                | "published LOOP options"
                                | "shared Runner selector"
                                | "shared Runner options"
                                | "closing schedule menu"
                                | "schedule submit"
                                | "saved schedule row"
                                | "saved definition readback"
                                | "owner logout"
                                | "viewer schedules"
                                | "viewer original history"
                                | "viewer denied write and readback"),
                            ) => stage,
                            _ => "unknown driver stage",
                        };
                        let count = |key: &str| {
                            receipt[key]
                                .as_u64()
                                .filter(|count| *count < 1000)
                                .unwrap_or(0)
                        };
                        last_observation = Some(format!(
                            "awaiting={stage}, dialogs={}, menus={}, options={}, alerts={}",
                            count("dialogs"),
                            count("menus"),
                            count("options"),
                            count("alerts"),
                        ));
                    } else if receipt.get("failure").is_some() {
                        let failure = match receipt["failure"].as_str() {
                            Some(
                                "owner scoped Portal session and WASM"
                                | "viewer scoped Portal session and WASM",
                            ) => "Portal session, WASM or bootstrap",
                            Some("read saved definition") => "saved definition readback",
                            Some("viewer saw write controls") => "viewer controls were writable",
                            Some("viewer denied write and reconciled original history") => {
                                "viewer 403 or original history"
                            }
                            _ => "unexpected page operation",
                        };
                        return Err(format!("{phase} phase failed at {failure}"));
                    } else {
                        return Ok(receipt);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await;
    outcome.map_err(|_| {
        let observation = last_observation
            .as_deref()
            .unwrap_or("no structured page progress");
        format!("timed out during the {phase} phase ({observation}, callbacks={callbacks})")
    })?
}
