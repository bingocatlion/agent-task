#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use tauri::{Manager, State, WebviewWindow};

mod team;

type LaunchError = Box<dyn std::error::Error>;

struct Hub {
    address: SocketAddr,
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

fn owner_token(dir: &Path) -> Result<String, LaunchError> {
    let path = dir.join("owner.token");
    if path.exists() {
        return Ok(std::fs::read_to_string(path)?.trim().to_owned());
    }
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(|error| error.to_string())?;
    let token: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    let temp = dir.join("owner.token.new");
    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(temp, path)?;
    Ok(token)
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
        let token = owner_token(dir)?;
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
    let method = match method.as_str() {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        "DELETE"
            if path.strip_prefix("/api/hub/v1/agents/").is_some_and(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            }) =>
        {
            reqwest::Method::DELETE
        }
        _ => return Err("无效的 Hub API 方法".into()),
    };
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

fn main() {
    tauri::Builder::default()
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
            app.manage(Hub::launch(&dir, &resources).map_err(|error| error.to_string()));
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            local_request,
            local_address,
            team::open_team_workspace
        ])
        .run(tauri::generate_context!())
        .expect("cannot run Mantis desktop");
}
