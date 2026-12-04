#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use tauri::{Manager, State, WebviewWindow};

mod desktop_credentials;
mod desktop_monitor;
mod mcp;
mod team;

type LaunchError = Box<dyn std::error::Error>;

struct Hub {
    address: SocketAddr,
    data_dir: PathBuf,
    token: String,
    client: reqwest::Client,
    _process: Sidecar,
    _lock: File,
}

struct Sidecar(Child);

impl Drop for Sidecar {
    fn drop(&mut self) {
        // Closing the pipe normally allows the Hub to shut down and checkpoint.
        drop(self.0.stdin.take());
        for _ in 0..20 {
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
struct Reply {
    status: u16,
    body: String,
}

fn sidecar_path() -> Result<PathBuf, LaunchError> {
    let exe = std::env::current_exe()?;
    let name = format!("mantis-hub{}", std::env::consts::EXE_SUFFIX);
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

impl Hub {
    fn launch(dir: &Path, web: &Path) -> Result<Self, LaunchError> {
        std::fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("desktop.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(|_| "Mantis 已在运行")?;
        let token = desktop_credentials::owner_token(dir)?;
        let db = dir.join("mantis.db");
        let binary = sidecar_path()?;
        let init = new_command(&binary)
            .arg("init")
            .arg("-db")
            .arg(&db)
            .output()?;
        if !init.status.success() {
            return Err(format!(
                "本地数据库初始化失败 · {}",
                String::from_utf8_lossy(&init.stderr)
            )
            .into());
        }
        let mut cmd = new_command(&binary);
        cmd.args([
            "serve",
            "-listen",
            "127.0.0.1:0",
            "-print-address",
            "-parent-stdin",
            "-db",
        ])
        .arg(&db)
        .env("MANTIS_OWNER_TOKEN", &token)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
        if web.join("index.html").is_file() {
            cmd.arg("-web-dir").arg(web);
        }
        let mut sidecar = Sidecar(cmd.spawn()?);
        let stdout = sidecar.0.stdout.take().ok_or("读取不到 Hub 启动状态")?;
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
            let _ = tx.send(result);
        });
        let address: SocketAddr = rx.recv_timeout(Duration::from_secs(10))??.trim().parse()?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err("Hub 返回了无效的本地端口".into());
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            address,
            data_dir: dir.canonicalize()?,
            token,
            client,
            _process: sidecar,
            _lock: lock,
        })
    }
}

#[tauri::command]
fn local_address(
    window: WebviewWindow,
    hub: State<'_, Result<Hub, String>>,
) -> Result<String, String> {
    team::require_local_window(&window)?;
    let hub = hub.inner().as_ref().map_err(Clone::clone)?;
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
    hub: State<'_, Result<Hub, String>>,
) -> Result<LocalConnectionInfo, String> {
    team::require_local_window(&window)?;
    let hub = hub.inner().as_ref().map_err(Clone::clone)?;
    Ok(LocalConnectionInfo {
        address: format!("http://{}", hub.address),
        data_dir: hub.data_dir.display().to_string(),
        credential_store: desktop_credentials::STORAGE_KIND,
    })
}

#[tauri::command]
fn local_access_token(
    window: WebviewWindow,
    hub: State<'_, Result<Hub, String>>,
) -> Result<String, String> {
    team::require_local_window(&window)?;
    hub.inner()
        .as_ref()
        .map(|hub| hub.token.clone())
        .map_err(Clone::clone)
}

#[tauri::command]
async fn local_request(
    window: WebviewWindow,
    hub: State<'_, Result<Hub, String>>,
    path: String,
    method: String,
    body: Option<String>,
) -> Result<Reply, String> {
    team::require_local_window(&window)?;
    let hub = hub.inner().as_ref().map_err(Clone::clone)?;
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
                let sidecar = sidecar_path()?;
                sidecar
                    .parent()
                    .and_then(Path::parent)
                    .ok_or("无法定位 Mantis 安装目录")?
                    .join("Resources/web")
            } else {
                app.path().resource_dir()?.join("web")
            };
            app.manage(team::TeamSettings::new(&dir));
            app.manage(Hub::launch(&dir, &resources).map_err(|error| error.to_string()));
            app.manage(desktop_monitor::DesktopMonitor::open(&dir));
            desktop_monitor::start(app.handle());
            Ok(())
        })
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
            desktop_monitor::desktop_selected_project,
            desktop_monitor::select_desktop_project,
            desktop_monitor::desktop_notification_enabled,
            desktop_monitor::set_desktop_notification,
            mcp::local_mcp_probe,
            mcp::local_cli_path,
            team::open_team_workspace,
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
