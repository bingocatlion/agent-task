// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    LaunchError, Sidecar, desktop_credentials, local_hub::LocalHub, new_command, sidecar_path,
    start_sidecar, team,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, TryLockError};
use tauri::{Manager, State, WebviewWindow};

pub(crate) type LocalExecutionState = Mutex<Result<LocalExecution, String>>;

pub(crate) struct LocalExecution {
    runner: Result<Sidecar, String>,
    address: SocketAddr,
    process: Sidecar,
}

pub(crate) struct LocalExecutionConfig {
    directory: PathBuf,
    address: SocketAddr,
    hub_credential: String,
}

impl LocalExecutionConfig {
    pub(crate) fn load(parent: &Path) -> Result<Self, LaunchError> {
        let directory = parent.join("execution");
        fs::create_dir_all(&directory)?;
        let port_file = directory.join("listen-port");
        let stored = match fs::read_to_string(&port_file) {
            Ok(raw) => {
                let port: u16 = raw.trim().parse()?;
                if port == 0 {
                    return Err("本地执行服务端口配置无效".into());
                }
                port
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let listener = TcpListener::bind("127.0.0.1:0")?;
                let port = listener.local_addr()?.port();
                // Keep the chosen address across upgrades and failed starts so
                // that existing Hub bindings keep their original target.
                let temporary = port_file.with_extension("new");
                fs::write(&temporary, format!("{port}\n"))?;
                fs::rename(temporary, port_file)?;
                port
            }
            Err(error) => return Err(error.into()),
        };
        let secret_dir = directory.join("hub-dispatch");
        fs::create_dir_all(&secret_dir)?;
        Ok(Self {
            directory,
            address: SocketAddr::from(([127, 0, 0, 1], stored)),
            hub_credential: desktop_credentials::owner_token(&secret_dir)?,
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn configure_hub(&self, command: &mut Command) {
        command
            .env("MANTIS_LOOPFORGE_URL", format!("http://{}", self.address))
            .env("MANTIS_LOOPFORGE_TOKEN", &self.hub_credential);
    }
}

impl LocalExecution {
    pub(crate) fn launch(config: &LocalExecutionConfig) -> Result<Self, LaunchError> {
        let dir = &config.directory;
        let db = dir.join("execution.sqlite");
        let binary = sidecar_path("mantis-execution")?;
        let init = new_command(&binary)
            .current_dir(dir)
            .args(["-db-driver", "sqlite", "-db-action", "init", "-sqlite-path"])
            .arg(&db)
            .output()?;
        if !init.status.success() {
            return Err(format!(
                "执行库初始化失败 · {}",
                String::from_utf8_lossy(&init.stderr).trim()
            )
            .into());
        }

        let secret = desktop_credentials::owner_token(dir)?;
        let credential_key = local_credential_key(dir, "project-credentials")?;
        let bot_credential_key = local_credential_key(dir, "bot-credentials")?;
        let runner_dir = dir.join("runner");
        fs::create_dir_all(&runner_dir)?;
        let runner_token = desktop_credentials::owner_token(&runner_dir)?;
        let mut command = local_command(&binary);
        command
            .current_dir(dir)
            .args(["-desktop-sidecar", "-db-driver", "sqlite", "-role", "all"])
            .arg("-addr")
            .arg(config.address.to_string())
            .arg("-sqlite-path")
            .arg(db)
            .arg("-workspaces")
            .arg(dir.join("workspaces"))
            .env("AGENTFLOW_SESSION_SECRET", secret)
            .env("AGENTFLOW_PROJECT_CREDENTIAL_KEY", credential_key)
            .env(
                "AGENTFLOW_CREDENTIAL_KEYS",
                format!("local-v1:{bot_credential_key}"),
            )
            .env("MANTIS_DESKTOP_DISPATCH_TOKEN", &config.hub_credential)
            .env("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", &runner_token)
            .stderr(log_file(&dir.join("service.log"))?);
        let (process, address) = start_sidecar(&mut command, "执行服务")
            .map_err(|error| format!("执行服务启动失败 · {error} · execution/service.log"))?;
        if address != config.address {
            return Err("执行服务返回了不同的端口".into());
        }
        let runner =
            launch_runner(&runner_dir, address, &runner_token).map_err(|error| error.to_string());
        Ok(Self {
            address,
            process,
            runner,
        })
    }
}

fn local_credential_key(dir: &Path, scope: &str) -> Result<String, LaunchError> {
    let key_dir = dir.join(scope);
    fs::create_dir_all(&key_dir)?;
    // Use a dedicated seed in the same local credential store as the other sidecars.
    let seed = desktop_credentials::owner_token(&key_dir)?;
    Ok(STANDARD.encode(Sha256::digest(seed.as_bytes())))
}

fn local_command(binary: &Path) -> Command {
    let mut command = new_command(binary);
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy().to_ascii_uppercase();
        if name.starts_with("AGENTFLOW_") || name.starts_with("MANTIS_") {
            command.env_remove(key);
        }
    }
    command
}

fn log_file(path: &Path) -> std::io::Result<fs::File> {
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn launch_runner(dir: &Path, address: SocketAddr, token: &str) -> Result<Sidecar, LaunchError> {
    let binary = sidecar_path("mantis-runner")?;
    let child = local_command(&binary)
        .current_dir(dir)
        .args([
            "-parent-stdin",
            "-auto-update=false",
            "-name",
            "Mantis Local Runner",
            "-server",
        ])
        .arg(format!("http://{address}"))
        .arg("-state")
        .arg(dir.join("state.json"))
        .arg("-workspace")
        .arg(dir.join("workspaces"))
        .env("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", token)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(log_file(&dir.join("runner.log"))?)
        .spawn()?;
    Ok(Sidecar(child))
}

pub(crate) fn running_address(local: &LocalExecutionState) -> Result<String, String> {
    let mut locked = local.lock().map_err(|_| "无法读取执行服务状态")?;
    let service = locked.as_mut().map_err(|error| error.clone())?;
    match service
        .process
        .0
        .try_wait()
        .map_err(|error| error.to_string())?
    {
        None => Ok(format!("http://{}", service.address)),
        Some(status) => Err(format!("执行服务已退出 · {status}")),
    }
}

#[derive(Serialize)]
pub(crate) struct LocalExecutionStatus {
    address: Option<String>,
    error: Option<String>,
    runner_error: Option<String>,
}

#[tauri::command]
pub(crate) fn local_execution_status(
    window: WebviewWindow,
    execution: State<'_, LocalExecutionState>,
) -> Result<LocalExecutionStatus, String> {
    team::require_local_window(&window)?;
    let mut local = match execution.try_lock() {
        Ok(local) => local,
        Err(TryLockError::WouldBlock) => {
            return Ok(LocalExecutionStatus {
                address: None,
                error: Some("执行服务正在恢复".into()),
                runner_error: None,
            });
        }
        Err(TryLockError::Poisoned(_)) => return Err("无法读取执行服务状态".into()),
    };
    match &mut *local {
        Ok(service) => match service.process.0.try_wait() {
            Ok(None) => Ok(LocalExecutionStatus {
                address: Some(format!("http://{}", service.address)),
                error: None,
                runner_error: match &mut service.runner {
                    Ok(child) => child
                        .0
                        .try_wait()
                        .map_err(|error| error.to_string())?
                        .map(|status| format!("Runner 已退出 · {status}")),
                    Err(error) => Some(error.clone()),
                },
            }),
            Ok(Some(status)) => Ok(LocalExecutionStatus {
                address: None,
                error: Some(format!("执行服务已退出 · {status}")),
                runner_error: None,
            }),
            Err(error) => Err(error.to_string()),
        },
        Err(error) => Ok(LocalExecutionStatus {
            address: None,
            error: Some(error.clone()),
            runner_error: None,
        }),
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExecutionComponent {
    Service,
    Runner,
}

#[tauri::command]
pub(crate) async fn restart_local_execution(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    component: Option<ExecutionComponent>,
) -> Result<(), String> {
    team::require_local_window(&window)?;
    let dir = hub.directory()?.to_path_buf();
    let app = window.app_handle().clone();
    tauri::async_runtime::spawn_blocking(move || {
        let state = app.state::<LocalExecutionState>();
        let mut locked = state.lock().map_err(|_| "无法更新执行服务状态")?;
        if let Ok(service) = &mut *locked
            && service
                .process
                .0
                .try_wait()
                .map_err(|error| error.to_string())?
                .is_none()
        {
            if matches!(component, Some(ExecutionComponent::Service)) {
                return Ok(());
            }
            if let Ok(runner) = &mut service.runner
                && runner
                    .0
                    .try_wait()
                    .map_err(|error| error.to_string())?
                    .is_none()
            {
                return Ok(());
            }
            let runner_dir = dir.join("execution/runner");
            let token =
                desktop_credentials::owner_token(&runner_dir).map_err(|error| error.to_string())?;
            service.runner = launch_runner(&runner_dir, service.address, &token)
                .map_err(|error| error.to_string());
            return service.runner.as_ref().map(|_| ()).map_err(Clone::clone);
        }
        if matches!(component, Some(ExecutionComponent::Runner)) {
            return Err("请先恢复本地执行服务".into());
        }
        // Stop an old Runner before its former server starts accepting again.
        let previous = std::mem::replace(&mut *locked, Err("执行服务正在启动".into()));
        drop(previous);
        *locked = LocalExecutionConfig::load(&dir)
            .and_then(|config| LocalExecution::launch(&config))
            .map_err(|error| error.to_string());
        locked.as_ref().map(|_| ()).map_err(Clone::clone)
    })
    .await
    .map_err(|error| error.to_string())?
}
