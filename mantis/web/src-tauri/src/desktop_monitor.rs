// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    local_hub::{Hub, LocalHub},
    team,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tauri::{
    AppHandle, Manager, State, WebviewWindow,
    menu::{Menu, MenuItem},
    tray::TrayIconBuilder,
};
use tauri_plugin_notification::NotificationExt;

const TRAY_ID: &str = "mantis-projects";
const POLL_INTERVAL: Duration = Duration::from_secs(3);
const EVENT_PAGE_SIZE: usize = 200;
const MAX_EVENT_PAGES: usize = 8;
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn advances_only_new_events_and_reports_only_summary_counts() {
        let snapshot = serde_json::from_str::<ProjectSnapshot>(
            r#"{"event_cursor":9,"tasks":[{"id":"a","status":"review","title":"Hidden title"}]}"#,
        )
        .unwrap();
        let events = serde_json::from_str::<EventPage>(
            r#"{"items":[
            {"cursor":4,"task_id":"a","kind":"task_handoff","status":"review"},
            {"cursor":6,"task_id":"a","kind":"task_handoff","status":"review"},
            {"cursor":7,"task_id":"a","kind":"task_handoff","status":"review"},
            {"cursor":8,"task_id":"b","kind":"task_handoff","status":"review"},
            {"cursor":9,"task_id":"c","kind":"lease_expired","status":"todo"},
            {"cursor":10,"task_id":"d","kind":"lease_expired","status":"todo"}]}"#,
        )
        .unwrap();
        let notice = summarize(4, &snapshot, &events.items);
        assert_eq!((notice.review, notice.expired), (1, 1));
        assert_eq!(
            notice.body().as_deref(),
            Some("新增 1 项待审核，1 项租约过期。")
        );
        assert_eq!(summarize(9, &snapshot, &events.items).body(), None);
    }

    #[test]
    fn notifies_only_new_pending_agent_registrations() {
        let snapshot =
            serde_json::from_str::<ProjectSnapshot>(r#"{"event_cursor":8,"tasks":[]}"#).unwrap();
        let events = serde_json::from_str::<EventPage>(
            r#"{"items":[
            {"cursor":4,"actor":"old","kind":"registration_pending","status":"pending"},
            {"cursor":5,"actor":"decided","kind":"registration_pending","status":"pending"},
            {"cursor":6,"actor":"decided","kind":"registration_approved","status":"approved"},
            {"cursor":8,"actor":"new","kind":"registration_pending","status":"pending"},
            {"cursor":9,"actor":"future","kind":"registration_pending","status":"pending"}]}"#,
        )
        .unwrap();
        assert_eq!(
            summarize(4, &snapshot, &events.items).body().as_deref(),
            Some("新增 1 个 Agent 注册待批准。")
        );
        assert_eq!(summarize(8, &snapshot, &events.items).body(), None);
    }

    #[test]
    fn persists_each_project_cursor_and_fences_delivery_after_unsubscribe() {
        let mut nonce = [0_u8; 8];
        getrandom::fill(&mut nonce).unwrap();
        let path = std::env::temp_dir().join(format!(
            "mantis-monitor-fixture-{:016x}",
            u64::from_ne_bytes(nonce)
        ));
        fs::create_dir(&path).unwrap();
        let monitor = DesktopMonitor::open(&path).unwrap();
        monitor
            .change(|settings| {
                settings.selected_project = Some("demo".into());
                settings.subscriptions.insert("demo".into(), 7);
                settings.subscriptions.insert("other".into(), 1);
                true
            })
            .unwrap();
        let delivered = Cell::new(0);
        monitor
            .commit_notification("demo", 1, 7, 12, || delivered.set(delivered.get() + 1))
            .unwrap();
        monitor
            .commit_notification("demo", 1, 7, 12, || delivered.set(delivered.get() + 1))
            .unwrap();
        assert_eq!(delivered.get(), 1);
        let restarted = DesktopMonitor::open(&path).unwrap();
        let current = restarted.current.lock().unwrap().preferences.clone();
        assert_eq!(current.selected_project.as_deref(), Some("demo"));
        assert_eq!(current.subscriptions["demo"], 12);
        assert_eq!(current.subscriptions["other"], 1);
        restarted
            .change(|prefs| prefs.subscriptions.remove("demo").is_some())
            .unwrap();
        restarted
            .change(|prefs| prefs.subscriptions.insert("demo".into(), 12).is_none())
            .unwrap();
        restarted
            .commit_notification("demo", 0, 12, 15, || delivered.set(delivered.get() + 1))
            .unwrap();
        assert_eq!(
            delivered.get(),
            1,
            "an old in-flight poll must be fenced even after resubscribing"
        );
        restarted
            .commit_notification("demo", 2, 12, 15, || delivered.set(delivered.get() + 1))
            .unwrap();
        assert_eq!(delivered.get(), 2);
        fs::remove_file(path.join("desktop-monitor.json")).unwrap();
        fs::remove_dir(path).unwrap();
    }
}

#[derive(serde::Deserialize)]
struct ProjectSnapshot {
    tasks: Vec<TaskSummary>,
    event_cursor: u64,
}

#[derive(serde::Deserialize)]
struct TaskSummary {
    id: String,
    status: String,
}

#[derive(serde::Deserialize)]
struct EventPage {
    items: Vec<ProjectEvent>,
}

#[derive(serde::Deserialize)]
struct ProjectEvent {
    cursor: u64,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    actor: String,
    kind: String,
    #[serde(default)]
    status: String,
}

#[derive(Default)]
struct Notice {
    review: usize,
    expired: usize,
    blocked: usize,
    registrations: usize,
}

impl Notice {
    fn body(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.review > 0 {
            parts.push(format!("新增 {} 项待审核", self.review));
        }
        if self.expired > 0 {
            parts.push(format!("{} 项租约过期", self.expired));
        }
        if self.blocked > 0 {
            parts.push(format!("{} 项达到重试上限并阻塞", self.blocked));
        }
        if self.registrations > 0 {
            parts.push(format!("新增 {} 个 Agent 注册待批准", self.registrations));
        }
        if parts.is_empty() {
            None
        } else {
            Some(parts.join("，") + "。")
        }
    }
}

fn summarize(after: u64, snapshot: &ProjectSnapshot, events: &[ProjectEvent]) -> Notice {
    let awaiting_review: HashSet<_> = snapshot
        .tasks
        .iter()
        .filter(|task| task.status == "review")
        .map(|task| task.id.as_str())
        .collect();
    let mut submitted = HashSet::new();
    let mut expired = HashSet::new();
    let mut blocked = HashSet::new();
    let mut registrations = HashSet::new();
    for event in events
        .iter()
        .filter(|event| event.cursor > after && event.cursor <= snapshot.event_cursor)
    {
        match (event.kind.as_str(), event.status.as_str()) {
            ("task_handoff", "review") if awaiting_review.contains(event.task_id.as_str()) => {
                submitted.insert(event.task_id.as_str());
            }
            ("lease_expired", _) => {
                expired.insert(event.cursor);
                if event.status == "blocked" {
                    blocked.insert(event.cursor);
                }
            }
            ("registration_pending", "pending") if !event.actor.is_empty() => {
                registrations.insert(event.actor.as_str());
            }
            ("registration_approved" | "registration_rejected" | "registration_expired", _) => {
                registrations.remove(event.actor.as_str());
            }
            _ => {}
        }
    }
    Notice {
        review: submitted.len(),
        expired: expired.len(),
        blocked: blocked.len(),
        registrations: registrations.len(),
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
struct Preferences {
    selected_project: Option<String>,
    subscriptions: BTreeMap<String, u64>,
}

#[derive(Default)]
struct MonitorState {
    preferences: Preferences,
    generation: u64,
}

pub(crate) struct DesktopMonitor {
    path: PathBuf,
    current: Mutex<MonitorState>,
}

impl DesktopMonitor {
    pub(crate) fn open(directory: &Path) -> Result<Self, String> {
        let path = directory.join("desktop-monitor.json");
        let mut preferences = match fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice::<Preferences>(&bytes).map_err(|_| "桌面通知配置无效")?
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Preferences::default(),
            Err(_) => return Err("无法读取桌面通知配置".into()),
        };
        preferences.selected_project = preferences
            .selected_project
            .filter(|project| valid_project(project));
        preferences
            .subscriptions
            .retain(|project, _| valid_project(project));
        Ok(Self {
            path,
            current: Mutex::new(MonitorState {
                preferences,
                generation: 0,
            }),
        })
    }

    fn save(&self, value: &Preferences) -> Result<(), String> {
        let save = (|| -> io::Result<()> {
            let bytes = serde_json::to_vec(value)?;
            let temporary = self.path.with_extension("new");
            let mut options = OpenOptions::new();
            options.create(true).truncate(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(temporary, &self.path)?;
            Ok(())
        })();
        save.map_err(|_| "无法保存桌面通知配置".into())
    }

    fn change(&self, mutate: impl FnOnce(&mut Preferences) -> bool) -> Result<(), String> {
        let mut current = self.current.lock().map_err(|_| "无法更新桌面通知配置")?;
        let mut next = current.preferences.clone();
        if mutate(&mut next) {
            self.save(&next)?;
            current.preferences = next;
            current.generation = current.generation.wrapping_add(1);
        }
        Ok(())
    }

    fn commit_notification(
        &self,
        project: &str,
        generation: u64,
        starting_cursor: u64,
        cursor: u64,
        notify: impl FnOnce(),
    ) -> Result<(), String> {
        let mut current = self.current.lock().map_err(|_| "无法保存桌面通知游标")?;
        if current.generation != generation
            || current.preferences.subscriptions.get(project) != Some(&starting_cursor)
        {
            return Ok(());
        }
        let mut next = current.preferences.clone();
        if cursor == starting_cursor {
            return Ok(());
        }
        next.subscriptions.insert(project.to_owned(), cursor);
        self.save(&next)?;
        current.preferences = next;
        // Serialize delivery with preference changes, including unsubscribe.
        notify();
        Ok(())
    }
}

pub(crate) fn valid_project(id: &str) -> bool {
    let mut bytes = id.bytes();
    id.len() <= 128
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

#[tauri::command]
pub(crate) fn desktop_selected_project(
    window: WebviewWindow,
    monitor: State<'_, Result<DesktopMonitor, String>>,
) -> Result<Option<String>, String> {
    team::require_local_window(&window)?;
    let monitor = monitor.inner().as_ref().map_err(Clone::clone)?;
    let current = monitor.current.lock().map_err(|_| "无法读取桌面通知配置")?;
    Ok(current.preferences.selected_project.clone())
}

#[tauri::command]
pub(crate) fn select_desktop_project(
    window: WebviewWindow,
    monitor: State<'_, Result<DesktopMonitor, String>>,
    project: String,
) -> Result<(), String> {
    team::require_local_window(&window)?;
    let monitor = monitor.inner().as_ref().map_err(Clone::clone)?;
    if !valid_project(&project) {
        return Err("无效的项目 ID".into());
    }
    monitor.change(|prefs| {
        if prefs.selected_project.as_deref() == Some(&project) {
            return false;
        }
        prefs.selected_project = Some(project);
        true
    })
}

#[tauri::command]
pub(crate) fn desktop_notification_enabled(
    window: WebviewWindow,
    monitor: State<'_, Result<DesktopMonitor, String>>,
    project: String,
) -> Result<bool, String> {
    team::require_local_window(&window)?;
    let monitor = monitor.inner().as_ref().map_err(Clone::clone)?;
    let current = monitor.current.lock().map_err(|_| "无法读取桌面通知配置")?;
    Ok(current.preferences.subscriptions.contains_key(&project))
}

#[tauri::command]
pub(crate) async fn set_desktop_notification(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    monitor: State<'_, Result<DesktopMonitor, String>>,
    project: String,
    enabled: bool,
) -> Result<(), String> {
    team::require_local_window(&window)?;
    let monitor = monitor.inner().as_ref().map_err(Clone::clone)?;
    if !enabled {
        return monitor.change(|prefs| prefs.subscriptions.remove(&project).is_some());
    }
    let hub = hub.running()?;
    let snapshot = read_snapshot(&hub, &project).await?;
    monitor.change(|prefs| {
        if prefs.subscriptions.contains_key(&project) {
            return false;
        }
        prefs.subscriptions.insert(project, snapshot.event_cursor);
        true
    })
}

async fn read_json<T: DeserializeOwned>(hub: &Hub, path: &str) -> Result<T, String> {
    hub.client
        .get(format!("http://{}/api/hub/v1/{path}", hub.address))
        .bearer_auth(&hub.token)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| "无法读取本地 Hub 项目状态")?
        .json()
        .await
        .map_err(|_| "本地 Hub 返回了无效的项目状态".into())
}

async fn read_snapshot(hub: &Hub, project: &str) -> Result<ProjectSnapshot, String> {
    if !valid_project(project) {
        return Err("无效的项目 ID".into());
    }
    read_json(hub, &format!("projects/{project}/snapshot")).await
}

#[derive(Deserialize)]
struct AgentSummary {
    state: String,
}

async fn update_tray(
    app: &AppHandle,
    summary: &MenuItem<tauri::Wry>,
    hub: &Hub,
    project: &str,
    snapshot: &ProjectSnapshot,
) -> Result<(), String> {
    let agents: Vec<AgentSummary> = read_json(hub, &format!("projects/{project}/agents")).await?;
    let review = snapshot
        .tasks
        .iter()
        .filter(|task| task.status == "review")
        .count();
    let doing = snapshot
        .tasks
        .iter()
        .filter(|task| task.status == "doing")
        .count();
    let working = agents.iter().filter(|agent| agent.state == "doing").count();
    let idle = agents
        .iter()
        .filter(|agent| agent.state == "online")
        .count();
    let message = format!("待审核 {review} · 进行中 {doing} · Agent 工作 {working} / 空闲 {idle}");
    summary
        .set_text(&message)
        .map_err(|error| error.to_string())?;
    if let Some(tray) = app.tray_by_id(TRAY_ID) {
        tray.set_tooltip(Some(&message))
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "macos")]
        tray.set_title(Some(format!("{review}")))
            .map_err(|error| error.to_string())?;
    }
    #[cfg(debug_assertions)]
    eprintln!("Mantis tray counts: review={review} doing={doing} working={working} idle={idle}");
    Ok(())
}

async fn poll_notifications(
    app: &AppHandle,
    monitor: &DesktopMonitor,
    hub: &Hub,
    project: &str,
    generation: u64,
    after: u64,
    snapshot: &ProjectSnapshot,
) -> Result<(), String> {
    if after >= snapshot.event_cursor {
        return monitor.commit_notification(
            project,
            generation,
            after,
            snapshot.event_cursor,
            || {},
        );
    }
    let mut next = after;
    let mut events = Vec::new();
    for _ in 0..MAX_EVENT_PAGES {
        let page: EventPage =
            read_json(hub, &format!("projects/{project}/events?after={next}")).await?;
        let last_page = page.items.len() < EVENT_PAGE_SIZE;
        let start = next;
        for event in page
            .items
            .into_iter()
            .filter(|event| event.cursor > start && event.cursor <= snapshot.event_cursor)
        {
            next = next.max(event.cursor);
            events.push(event);
        }
        if next == start || next >= snapshot.event_cursor || last_page {
            break;
        }
    }
    let notice = summarize(after, snapshot, &events);
    monitor.commit_notification(project, generation, after, next, || {
        let Some(body) = notice.body() else {
            return;
        };
        let sent = app
            .notification()
            .builder()
            .title("Mantis Hub")
            .body(body)
            .show();
        if sent.is_err() {
            eprintln!("Mantis system notification could not be submitted");
        }
        #[cfg(debug_assertions)]
        if sent.is_ok() {
            eprintln!(
                "Mantis system notification submitted: review={} expired={} blocked={} registrations={}",
                notice.review, notice.expired, notice.blocked, notice.registrations
            );
        }
    })
}

pub(crate) fn show_main(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn build_tray(app: &AppHandle) -> tauri::Result<MenuItem<tauri::Wry>> {
    let open = MenuItem::with_id(app, "mantis-open", "打开 Mantis", true, None::<&str>)?;
    let summary = MenuItem::with_id(
        app,
        "mantis-counts",
        "尚未选择本地项目",
        false,
        None::<&str>,
    )?;
    let quit = MenuItem::with_id(app, "mantis-quit", "退出 Mantis", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&open, &summary, &quit])?;
    let mut tray = TrayIconBuilder::with_id(TRAY_ID)
        .menu(&menu)
        .tooltip("Mantis Hub")
        .on_menu_event(|app, event| match event.id().as_ref() {
            "mantis-open" => show_main(app),
            "mantis-quit" => app.exit(0),
            _ => {}
        });
    if let Some(icon) = app.default_window_icon() {
        tray = tray.icon(icon.clone());
    }
    tray.build(app)?;
    Ok(summary)
}

pub(crate) fn has_tray(app: &AppHandle) -> bool {
    app.tray_by_id(TRAY_ID).is_some()
}

pub(crate) fn start(app: &AppHandle) {
    let summary = build_tray(app)
        .map_err(|error| eprintln!("Mantis could not open the system tray: {error}"))
        .ok();
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        loop {
            refresh_monitor(&app, summary.as_ref()).await;
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    });
}

async fn refresh_monitor(app: &AppHandle, summary: Option<&MenuItem<tauri::Wry>>) {
    let hub = app.state::<LocalHub>();
    let monitor = app.state::<Result<DesktopMonitor, String>>();
    let Ok(hub) = hub.running() else {
        if let Some(summary) = summary {
            mark_tray_offline(app, summary);
        }
        return;
    };
    let Ok(monitor) = monitor.inner() else {
        return;
    };
    let (preferences, generation) = match monitor.current.lock() {
        Ok(current) => (current.preferences.clone(), current.generation),
        Err(_) => return,
    };
    let active = summary.and(preferences.selected_project.as_deref());
    let mut projects: HashSet<_> = preferences
        .subscriptions
        .keys()
        .map(String::as_str)
        .collect();
    if let Some(project) = active {
        projects.insert(project);
    }
    for project in projects {
        if let Ok(snapshot) = read_snapshot(&hub, project).await {
            if let Some(summary) = summary.filter(|_| active == Some(project))
                && update_tray(app, summary, &hub, project, &snapshot)
                    .await
                    .is_err()
            {
                mark_tray_offline(app, summary);
            }
            if let Some(after) = preferences.subscriptions.get(project) {
                let _ =
                    poll_notifications(app, monitor, &hub, project, generation, *after, &snapshot)
                        .await;
            }
        } else if let Some(summary) = summary.filter(|_| active == Some(project)) {
            mark_tray_offline(app, summary);
        }
    }
}

fn mark_tray_offline(app: &AppHandle, summary: &MenuItem<tauri::Wry>) {
    let message = "本地 Hub 无法同步";
    let _ = summary.set_text(message);
    if let Some(tray) = app.tray_by_id(TRAY_ID) {
        let _ = tray.set_tooltip(Some(message));
        #[cfg(target_os = "macos")]
        let _ = tray.set_title(None::<String>);
    }
}
