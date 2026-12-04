// SPDX-License-Identifier: GPL-3.0-only
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tauri::{Manager, State, Url, WebviewUrl, WebviewWindow, WebviewWindowBuilder};

const TEAM_WINDOW: &str = "team";

fn can_open_team_url(url: &Url) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    matches!(
        (url.scheme(), url.host_str()),
        ("https", Some(_)) | ("http", Some("localhost" | "127.0.0.1" | "[::1]"))
    )
}

fn team_url(address: &str) -> Result<Url, String> {
    let invalid = || "请输入 HTTPS 团队地址。本机地址可以使用 HTTP。".to_owned();
    let url = Url::parse(address.trim()).map_err(|_| invalid())?;
    if !can_open_team_url(&url) {
        return Err(invalid());
    }
    Ok(url)
}

fn stored_team_url(url: &Url) -> Url {
    let mut address = url.clone();
    address.set_query(None);
    address.set_fragment(None);
    address
}

pub(crate) struct TeamSettings {
    directory: PathBuf,
    writes: Mutex<()>,
}

impl TeamSettings {
    pub(crate) fn new(directory: &Path) -> Self {
        Self {
            directory: directory.to_path_buf(),
            writes: Mutex::new(()),
        }
    }

    fn load(&self) -> Result<Option<String>, String> {
        let path = self.directory.join("team-workspace.json");
        let saved = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("无法读取团队工作台设置".into()),
        };
        let address: String =
            serde_json::from_slice(&saved).map_err(|_| "团队工作台设置格式无效")?;
        Ok(Some(stored_team_url(&team_url(&address)?).to_string()))
    }

    fn save(&self, url: &Url) -> Result<(), String> {
        let _guard = self.writes.lock().map_err(|_| "无法更新团队工作台设置")?;
        let result = (|| -> io::Result<()> {
            fs::create_dir_all(&self.directory)?;
            let bytes = serde_json::to_vec(stored_team_url(url).as_str())?;
            let temp = self
                .directory
                .join(format!("team-workspace.{}.new", std::process::id()));
            let mut options = OpenOptions::new();
            options.create(true).truncate(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(temp, self.directory.join("team-workspace.json"))?;
            Ok(())
        })();
        result.map_err(|_| "无法保存团队工作台地址".into())
    }
}

pub(crate) fn require_local_window(window: &WebviewWindow) -> Result<(), String> {
    let deny = || "此操作仅在本地 Hub 窗口中可用".to_owned();
    if window.label() != "main" {
        return Err(deny());
    }
    let url = window.url().map_err(|_| deny())?;
    let bundled = url.port().is_none()
        && matches!(
            (url.scheme(), url.host_str()),
            ("tauri", Some("localhost")) | ("http" | "https", Some("tauri.localhost"))
        );
    let development = tauri::is_dev()
        && window
            .config()
            .build
            .dev_url
            .as_ref()
            .is_some_and(|dev| dev.origin() == url.origin());
    if bundled || development {
        Ok(())
    } else {
        Err(deny())
    }
}

#[tauri::command]
pub(crate) fn stored_team_workspace(
    window: WebviewWindow,
    settings: State<'_, TeamSettings>,
) -> Result<Option<String>, String> {
    require_local_window(&window)?;
    settings.load()
}

#[tauri::command]
pub(crate) async fn open_team_workspace(
    window: WebviewWindow,
    settings: State<'_, TeamSettings>,
    address: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    let url = team_url(&address)?;
    settings.save(&url)?;
    if let Some(team) = window.get_webview_window(TEAM_WINDOW) {
        team.navigate(url).map_err(|error| error.to_string())?;
        return team.set_focus().map_err(|error| error.to_string());
    }
    WebviewWindowBuilder::new(window.app_handle(), TEAM_WINDOW, WebviewUrl::External(url))
        .title("Mantis · 团队工作台")
        .inner_size(1200., 800.)
        .on_navigation(can_open_team_url)
        .build()
        .map_err(|error| error.to_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{TeamSettings, stored_team_url, team_url};
    use std::fs;

    #[test]
    fn team_url_retains_supported_routes_and_rejects_credentials_or_untrusted_schemes() {
        let route = "https://mantis.example/execution/#/runs/run-42?project=team";
        assert_eq!(team_url(route).unwrap().as_str(), route);
        assert!(team_url("http://127.0.0.1:8090/#/projects").is_ok());
        for address in [
            "http://mantis.example/",
            "https://name:secret@mantis.example",
            "file:///tmp/index.html",
            "tauri://localhost",
            "javascript:alert(1)",
            "/execution/",
        ] {
            assert!(team_url(address).is_err(), "{address} should not open");
        }
    }

    #[test]
    fn remembers_the_deployment_path_without_session_query_or_fragment() {
        let address = "https://mantis.example/mantis/?session=synthetic#task/42";
        let requested = team_url(address).unwrap();
        assert_eq!(requested.as_str(), address);
        assert_eq!(
            stored_team_url(&requested).as_str(),
            "https://mantis.example/mantis/"
        );
        let mut nonce = [0_u8; 8];
        getrandom::fill(&mut nonce).unwrap();
        let directory = std::env::temp_dir().join(format!(
            "mantis-team-fixture-{:016x}",
            u64::from_ne_bytes(nonce)
        ));
        fs::create_dir(&directory).unwrap();
        let settings = TeamSettings::new(&directory);
        assert_eq!(settings.load().unwrap(), None);
        settings.save(&requested).unwrap();
        assert_eq!(
            TeamSettings::new(&directory).load().unwrap().as_deref(),
            Some("https://mantis.example/mantis/")
        );
        let saved = directory.join("team-workspace.json");
        assert!(!fs::read_to_string(&saved).unwrap().contains("synthetic"));
        fs::remove_file(saved).unwrap();
        fs::remove_dir(directory).unwrap();
    }
}
