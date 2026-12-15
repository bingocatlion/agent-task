#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use local_hub::LocalHub;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use tauri::{Manager, State, WebviewWindow};

mod checklist_writeback;
mod desktop_credentials;
mod desktop_monitor;
mod execution;
mod hub_dispatch;
mod local_execution;
mod local_hub;
mod mcp;
mod team;

type LaunchError = Box<dyn std::error::Error>;

struct Sidecar(Child);

impl Drop for Sidecar {
    fn drop(&mut self) {
        // Closing stdin lets a bundled service shut down and checkpoint.
        drop(self.0.stdin.take());
        for _ in 0..60 {
            if self.0.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(serde::Serialize)]
pub(crate) struct Reply {
    status: u16,
    body: String,
}

fn sidecar_path(name: &str) -> Result<PathBuf, LaunchError> {
    let exe = std::env::current_exe()?;
    let name = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    Ok(exe.with_file_name(name))
}

fn new_command(path: &Path) -> Command {
    let mut command = Command::new(path);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000);
    }
    command.stdin(Stdio::null());
    command
}

fn start_sidecar(cmd: &mut Command, service: &str) -> Result<(Sidecar, SocketAddr), LaunchError> {
    let mut sidecar = Sidecar(cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?);
    let stdout = sidecar.0.stdout.take().ok_or("无法读取本地服务启动状态")?;
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
        let _ = tx.send(result);
    });
    let output = rx.recv_timeout(Duration::from_secs(10))??;
    let address: SocketAddr = output
        .trim()
        .parse()
        .map_err(|_| format!("{service} 未返回有效的本地服务地址"))?;
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err(format!("{service} 返回了无效的本地端口").into());
    }
    Ok((sidecar, address))
}

fn lock_desktop_dir(dir: &Path) -> Result<File, LaunchError> {
    std::fs::create_dir_all(dir)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join("desktop.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|_| "Mantis 已在运行")?;
    Ok(lock)
}

#[tauri::command]
fn local_address(window: WebviewWindow, hub: State<'_, LocalHub>) -> Result<String, String> {
    team::require_local_window(&window)?;
    let hub = hub.running()?;
    Ok(format!("http://{}", hub.address))
}

#[derive(serde::Serialize)]
struct LocalConnectionInfo {
    address: String,
    data_dir: String,
    credential_store: &'static str,
}

#[tauri::command]
fn local_connection_info(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
) -> Result<LocalConnectionInfo, String> {
    team::require_local_window(&window)?;
    let hub = hub.running()?;
    Ok(LocalConnectionInfo {
        address: format!("http://{}", hub.address),
        data_dir: hub.data_dir.display().to_string(),
        credential_store: desktop_credentials::STORAGE_KIND,
    })
}

#[tauri::command]
fn local_access_token(window: WebviewWindow, hub: State<'_, LocalHub>) -> Result<String, String> {
    team::require_local_window(&window)?;
    Ok(hub.running()?.token.clone())
}

#[tauri::command]
async fn local_request(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    path: String,
    method: String,
    body: Option<String>,
) -> Result<Reply, String> {
    team::require_local_window(&window)?;
    let hub = hub.running()?;
    if !path.starts_with("/api/hub/v1/") || path.contains(['\\', '\r', '\n', '#']) {
        return Err("无效的 Hub API 路径".into());
    }
    let method = local_hub_method(&method, &path)?;
    let url: reqwest::Url = format!("http://{}{path}", hub.address)
        .parse()
        .map_err(|_| "无效的 Hub API 路径")?;
    if !url.path().starts_with("/api/hub/v1/") {
        return Err("无效的 Hub API 路径".into());
    }
    let mut request = hub.client.request(method, url).bearer_auth(&hub.token);
    if let Some(body) = body {
        request = request
            .header("Content-Type", "application/json")
            .body(body);
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    let status = response.status().as_u16();
    let body = response.text().await.map_err(|error| error.to_string())?;
    #[cfg(debug_assertions)]
    if path == "/api/hub/v1/whoami" && status == 200 {
        eprintln!("Mantis desktop connected to the local Hub");
    }
    Ok(Reply { status, body })
}

fn local_hub_method(method: &str, path: &str) -> Result<reqwest::Method, String> {
    match (method, path) {
        ("GET", _) => Ok(reqwest::Method::GET),
        ("POST", _) => Ok(reqwest::Method::POST),
        (
            "PUT",
            "/api/hub/v1/rule-sets/files"
            | "/api/hub/v1/rule-sets/bindings"
            | "/api/hub/v1/rule-overrides"
            | "/api/hub/v1/rule-variables",
        ) => Ok(reqwest::Method::PUT),
        ("DELETE", "/api/hub/v1/rule-sets/bindings") => Ok(reqwest::Method::DELETE),
        ("DELETE", path)
            if path.strip_prefix("/api/hub/v1/agents/").is_some_and(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            }) =>
        {
            Ok(reqwest::Method::DELETE)
        }
        _ => Err("无效的 Hub API 方法".into()),
    }
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_notification::init())
        .setup(|app| {
            let dir = if let Some(directory) = std::env::var_os("MANTIS_DESKTOP_DATA_DIR") {
                PathBuf::from(directory)
            } else {
                app.path().app_local_data_dir()?
            };
            let resources = if cfg!(target_os = "macos") {
                // The application bundle can be moved after installation. Locate its
                // packaged resources relative to Contents/MacOS.
                let sidecar = sidecar_path("mantis-hub")?;
                sidecar
                    .parent()
                    .and_then(Path::parent)
                    .ok_or("无法定位 Mantis 安装目录")?
                    .join("Resources/web")
            } else {
                app.path().resource_dir()?.join("web")
            };
            app.manage(team::TeamSettings::new(&dir));
            app.manage(team::TeamViews::new(&dir));
            team::install_menu(app.handle())?;
            app.manage(execution::Workbench::new(&dir)?);
            let locked_dir = lock_desktop_dir(&dir)
                .map(|lock| {
                    app.manage(lock);
                    dir.clone()
                })
                .map_err(|error| error.to_string());
            let config = locked_dir
                .as_ref()
                .map_err(Clone::clone)
                .and_then(|directory| {
                    local_execution::LocalExecutionConfig::load(directory)
                        .map_err(|error| error.to_string())
                });
            let hub = LocalHub::open(locked_dir, resources, config.as_ref().ok());
            let platform = config.and_then(|config| {
                local_execution::LocalExecution::launch(&config).map_err(|error| error.to_string())
            });
            if let Err(error) = &platform {
                eprintln!("Mantis 执行服务 · {error}");
            }
            app.manage(std::sync::Mutex::new(platform));
            app.manage(hub);
            app.manage(desktop_monitor::DesktopMonitor::open(&dir));
            desktop_monitor::start(app.handle());
            Ok(())
        })
        .on_menu_event(|app, event| team::menu_event(app, event.id().as_ref()))
        .on_window_event(|window, event| {
            if window.label() == "main"
                && desktop_monitor::has_tray(window.app_handle())
                && let tauri::WindowEvent::CloseRequested { api, .. } = event
            {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .invoke_handler(tauri::generate_handler![
            local_request,
            local_address,
            local_connection_info,
            local_access_token,
            checklist_writeback::write_desktop_checklist,
            local_hub::local_hub_status,
            local_hub::restart_local_hub,
            desktop_monitor::desktop_selected_project,
            desktop_monitor::select_desktop_project,
            desktop_monitor::desktop_notification_enabled,
            desktop_monitor::set_desktop_notification,
            mcp::local_mcp_probe,
            mcp::local_cli_path,
            team::open_team_workspace,
            local_execution::local_execution_status,
            local_execution::restart_local_execution,
            execution::execution_connection,
            execution::connect_execution,
            execution::connect_local_execution,
            execution::disconnect_execution,
            execution::execution_request,
            execution::execution_operation,
            execution::execution_operation_close,
            execution::execution_stream_open,
            execution::execution_stream_read,
            execution::execution_stream_close,
            execution::asset_upload::execution_asset_upload,
            execution::asset_upload::execution_asset_upload_chunk,
            execution::asset_upload::execution_asset_upload_close,
            execution::attachment_download::execution_save_attachment,
            execution::attachment_download::execution_save_open_file,
            hub_dispatch::desktop_dispatch_credential,
            hub_dispatch::save_desktop_dispatch_credential,
            hub_dispatch::desktop_dispatch_request,
            hub_dispatch::hub_workbench_request,
            hub_dispatch::bind_local_execution,
            team::stored_team_workspace
        ])
        .build(tauri::generate_context!())
        .expect("cannot build Mantis desktop")
        .run(|app, event| {
            #[cfg(target_os = "macos")]
            if let tauri::RunEvent::Reopen { .. } = event {
                desktop_monitor::show_main(app);
            }
            #[cfg(not(target_os = "macos"))]
            let _ = (app, event);
        });
}

#[cfg(test)]
mod local_hub_tests {
    use super::local_hub_method;
    use reqwest::Method;

    #[test]
    fn permits_only_exact_rule_mutation_routes_on_the_local_hub() {
        for (method, path) in [
            (Method::PUT, "/api/hub/v1/rule-sets/files"),
            (Method::PUT, "/api/hub/v1/rule-sets/bindings"),
            (Method::PUT, "/api/hub/v1/rule-overrides"),
            (Method::PUT, "/api/hub/v1/rule-variables"),
            (Method::DELETE, "/api/hub/v1/rule-sets/bindings"),
        ] {
            assert_eq!(local_hub_method(method.as_str(), path).unwrap(), method);
        }
        for (method, path) in [
            ("PUT", "/api/hub/v1/rule-sets"),
            ("PUT", "/api/hub/v1/rule-overrides?bypass=1"),
            ("PUT", "/api/hub/v1/rule-sets/../rule-overrides"),
            ("DELETE", "/api/hub/v1/rule-sets/bindings/other"),
            ("DELETE", "/api/hub/v1/rule-overrides"),
        ] {
            assert!(local_hub_method(method, path).is_err(), "{method} {path}");
        }
        assert!(local_hub_method("DELETE", "/api/hub/v1/agents/a_fixture").is_ok());
    }
}
