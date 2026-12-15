// SPDX-License-Identifier: GPL-3.0-only
use crate::local_execution::LocalExecutionConfig;
use crate::{
    LaunchError, Sidecar, desktop_credentials, hub_dispatch, new_command, sidecar_path,
    start_sidecar, team,
};
use serde::Serialize;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, RwLock, TryLockError};
use std::time::Duration;
use tauri::{Manager, State, WebviewWindow};

pub(crate) struct Hub {
    pub(crate) address: SocketAddr,
    pub(crate) data_dir: PathBuf,
    pub(crate) token: String,
    pub(crate) dispatch_credentials: hub_dispatch::Credentials,
    pub(crate) local_execution: Option<SocketAddr>,
    pub(crate) client: reqwest::Client,
    process: Mutex<Sidecar>,
}

impl Hub {
    fn launch(
        dir: &Path,
        web: &Path,
        execution: Option<&LocalExecutionConfig>,
        listen: SocketAddr,
    ) -> Result<Self, LaunchError> {
        let token = desktop_credentials::owner_token(dir)?;
        let db = dir.join("mantis.db");
        let binary = sidecar_path("mantis-hub")?;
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
        cmd.args(["serve", "-listen"])
            .arg(listen.to_string())
            .args(["-print-address", "-parent-stdin", "-db"])
            .arg(&db)
            .env("MANTIS_OWNER_TOKEN", &token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        if web.join("index.html").is_file() {
            cmd.arg("-web-dir").arg(web);
        }
        if let Some(execution) = execution {
            execution.configure_hub(&mut cmd);
        }
        let (sidecar, address) = start_sidecar(&mut cmd, "Hub")?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            address,
            data_dir: dir.canonicalize()?,
            token,
            dispatch_credentials: Default::default(),
            local_execution: execution.map(LocalExecutionConfig::address),
            client,
            process: Mutex::new(sidecar),
        })
    }
}

impl Hub {
    fn check_process(&self) -> Result<(), String> {
        let mut process = self.process.lock().map_err(|_| "无法读取本地 Hub 进程")?;
        match process.0.try_wait().map_err(|error| error.to_string())? {
            None => Ok(()),
            Some(status) => Err(format!("本地 Hub 已退出 · {status}")),
        }
    }
}

struct HubSlot {
    current: Result<Arc<Hub>, String>,
    listen: SocketAddr,
}

pub(crate) struct LocalHub {
    directory: Result<PathBuf, String>,
    web: PathBuf,
    slot: RwLock<HubSlot>,
}

impl LocalHub {
    pub(crate) fn open(
        directory: Result<PathBuf, String>,
        web: PathBuf,
        config: Option<&LocalExecutionConfig>,
    ) -> Self {
        let listen = SocketAddr::from(([127, 0, 0, 1], 0));
        let current = directory.as_ref().map_err(Clone::clone).and_then(|dir| {
            Hub::launch(dir, &web, config, listen)
                .map(Arc::new)
                .map_err(|error| error.to_string())
        });
        let listen = current.as_ref().map_or(listen, |hub| hub.address);
        if let Err(error) = &current {
            eprintln!("Mantis Hub · {error}");
        }
        Self {
            directory,
            web,
            slot: RwLock::new(HubSlot { current, listen }),
        }
    }

    pub(crate) fn directory(&self) -> Result<&Path, String> {
        self.directory.as_deref().map_err(Clone::clone)
    }

    pub(crate) fn running(&self) -> Result<Arc<Hub>, String> {
        let slot = self.slot.try_read().map_err(|error| match error {
            TryLockError::WouldBlock => "本地 Hub 正在启动",
            TryLockError::Poisoned(_) => "无法读取本地 Hub 状态",
        })?;
        let hub = slot.current.as_ref().map_err(Clone::clone)?;
        hub.check_process()?;
        Ok(Arc::clone(hub))
    }

    fn restart(&self) -> Result<(), String> {
        let dir = self.directory()?;
        let mut slot = self.slot.write().map_err(|_| "无法更新本地 Hub 状态")?;
        if slot
            .current
            .as_ref()
            .is_ok_and(|hub| hub.check_process().is_ok())
        {
            return Ok(());
        }
        let config = LocalExecutionConfig::load(dir).ok();
        slot.current = Hub::launch(dir, &self.web, config.as_ref(), slot.listen)
            .map(Arc::new)
            .map_err(|error| error.to_string());
        let hub = slot.current.as_ref().map_err(Clone::clone)?;
        slot.listen = hub.address;
        Ok(())
    }
}

#[derive(Serialize)]
pub(crate) struct HubStatus {
    address: Option<String>,
    error: Option<String>,
    can_retry: bool,
}

#[tauri::command]
pub(crate) fn local_hub_status(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
) -> Result<HubStatus, String> {
    team::require_local_window(&window)?;
    let can_retry = hub.directory.is_ok();
    Ok(match hub.running() {
        Ok(hub) => HubStatus {
            address: Some(format!("http://{}", hub.address)),
            error: None,
            can_retry,
        },
        Err(error) => HubStatus {
            address: None,
            error: Some(error),
            can_retry,
        },
    })
}

#[tauri::command]
pub(crate) async fn restart_local_hub(window: WebviewWindow) -> Result<(), String> {
    team::require_local_window(&window)?;
    let app = window.app_handle().clone();
    tauri::async_runtime::spawn_blocking(move || app.state::<LocalHub>().restart())
        .await
        .map_err(|error| error.to_string())?
}
