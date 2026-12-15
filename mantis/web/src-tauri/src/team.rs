// SPDX-License-Identifier: GPL-3.0-only
use crate::execution::Workbench;
use mantis_sdk::execution::WorkbenchCall;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tauri::{
    AppHandle, LogicalPosition, Manager, State, Url, WebviewUrl, WebviewWindow,
    menu::{Menu, MenuItem, Submenu},
    webview::{NewWindowResponse, WebviewBuilder},
};

const TEAM_VIEW: &str = "team-portal";
const RETURN_LOCAL: &str = "mantis-return-local";
const RELOAD_TEAM: &str = "mantis-reload-team";
const TEAM_PROTOCOL_VERSION: u32 = 1;

fn can_open_team_url(url: &Url) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    matches!(
        (url.scheme(), url.host_str()),
        ("https", Some(_)) | ("http", Some("localhost" | "127.0.0.1" | "[::1]"))
    )
}

pub(crate) fn team_url(address: &str) -> Result<Url, String> {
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

#[derive(Deserialize)]
struct PortalInfo {
    mount: String,
    protocol_version: Option<u32>,
    team_session: bool,
}

fn validate_portal(info: PortalInfo, address: &Url) -> Result<(), String> {
    if info.mount != address.path().trim_end_matches('/') {
        return Err("团队入口与服务器公布的部署路径不一致".into());
    }
    if info.protocol_version != Some(TEAM_PROTOCOL_VERSION) {
        return Err("团队工作台协议版本不兼容，请核对桌面端与服务端版本".into());
    }
    if !info.team_session {
        return Err("团队工作台尚未启用统一登录".into());
    }
    Ok(())
}

async fn check_team_portal(client: &reqwest::Client, address: &Url) -> Result<(), String> {
    let request = WorkbenchCall::GetTeamPortalConfig
        .request(&stored_team_url(address))
        .map_err(|_| "团队入口地址无效")?;
    let response = client
        .get(request.url)
        .header(reqwest::header::ACCEPT, request.accept)
        .header(reqwest::header::CACHE_CONTROL, "no-cache")
        .send()
        .await
        .map_err(|_| "无法连接团队入口，请核对地址和 TLS 证书")?;
    if !response.status().is_success() {
        return Err("该地址没有可用的 Mantis 团队入口".into());
    }
    let info = response
        .json()
        .await
        .map_err(|_| "团队工作台返回了无效的连接信息")?;
    validate_portal(info, address)
}

pub(crate) struct TeamSettings {
    directory: PathBuf,
    file: &'static str,
    writes: Mutex<()>,
}

impl TeamSettings {
    pub(crate) fn new(directory: &Path) -> Self {
        Self::named(directory, "team-workspace.json")
    }

    pub(crate) fn named(directory: &Path, file: &'static str) -> Self {
        Self {
            file,
            directory: directory.to_path_buf(),
            writes: Mutex::new(()),
        }
    }

    pub(crate) fn load(&self) -> Result<Option<String>, String> {
        let path = self.directory.join(self.file);
        let saved = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("无法读取团队工作台设置".into()),
        };
        let address: String =
            serde_json::from_slice(&saved).map_err(|_| "团队工作台设置格式无效")?;
        Ok(Some(stored_team_url(&team_url(&address)?).to_string()))
    }

    pub(crate) fn save(&self, url: &Url) -> Result<(), String> {
        let _guard = self.writes.lock().map_err(|_| "无法更新团队工作台设置")?;
        let result = (|| -> io::Result<()> {
            fs::create_dir_all(&self.directory)?;
            let bytes = serde_json::to_vec(stored_team_url(url).as_str())?;
            let temp = self
                .directory
                .join(format!("{}.{}.new", self.file, std::process::id()));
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
            fs::rename(temp, self.directory.join(self.file))?;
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

#[derive(Default)]
struct TeamNavigation {
    active: Option<Url>,
    routes: HashMap<Url, String>,
}

pub(crate) struct TeamViews {
    navigation: tokio::sync::Mutex<TeamNavigation>,
    #[cfg(target_os = "macos")]
    persistent_profiles: bool,
    #[cfg(not(target_os = "macos"))]
    profile_dir: PathBuf,
}

impl TeamViews {
    pub(crate) fn new(_dir: &Path) -> Self {
        Self {
            navigation: tokio::sync::Mutex::default(),
            #[cfg(target_os = "macos")]
            persistent_profiles: std::process::Command::new("/usr/bin/sw_vers")
                .arg("-productVersion")
                .output()
                .ok()
                .filter(|response| response.status.success())
                .and_then(|response| {
                    String::from_utf8_lossy(&response.stdout)
                        .split('.')
                        .next()?
                        .trim()
                        .parse::<u32>()
                        .ok()
                })
                .is_some_and(|version| version >= 14),
            #[cfg(not(target_os = "macos"))]
            profile_dir: _dir.join("team-browser"),
        }
    }
}

fn team_site(address: &Url) -> Url {
    let mut base = stored_team_url(address);
    base.set_path(&format!("{}/", address.path().trim_end_matches('/')));
    base
}

fn profile_identifier(site: &Url) -> [u8; 16] {
    let digest = Sha256::digest(site.as_str());
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    id
}

fn allow_team_navigation(target: &Url, site: &Url) -> bool {
    if !can_open_team_url(target) || target.host_str() == Some("tauri.localhost") {
        return false;
    }
    // HTTPS identity providers can redirect back to the portal. Only loopback
    // workspaces can navigate to loopback HTTP for development SSO.
    target.scheme() == "https" || site.scheme() == "http"
}

fn remember_team_route(navigation: &mut TeamNavigation, current: &Url) {
    if let Some(site) = &navigation.active
        && &team_site(current) == site
    {
        navigation.routes.insert(
            site.clone(),
            current.fragment().unwrap_or_default().to_owned(),
        );
    }
}

pub(crate) fn install_menu(app: &AppHandle) -> tauri::Result<()> {
    let menu = Menu::default(app)?;
    let local = MenuItem::with_id(
        app,
        RETURN_LOCAL,
        "返回本地工作台",
        true,
        Some("CmdOrCtrl+Shift+L"),
    )?;
    let reload = MenuItem::with_id(
        app,
        RELOAD_TEAM,
        "重新加载团队工作台",
        true,
        Some("CmdOrCtrl+Shift+R"),
    )?;
    menu.append(&Submenu::with_items(
        app,
        "工作台",
        true,
        &[&local, &reload],
    )?)?;
    app.set_menu(menu)?;
    Ok(())
}

pub(crate) fn menu_event(app: &AppHandle, id: &str) {
    match id {
        RETURN_LOCAL => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                if let Err(error) = return_to_local(&app).await {
                    eprintln!("Mantis 切回本地工作台失败 · {error}");
                }
            });
        }
        RELOAD_TEAM => {
            if let Some(team) = app.get_webview(TEAM_VIEW) {
                let _ = team.reload();
            }
        }
        _ => {}
    }
}

async fn return_to_local(app: &AppHandle) -> tauri::Result<()> {
    let state = app.state::<TeamViews>();
    let mut navigation = state.navigation.lock().await;
    if let Some(team) = app.get_webview(TEAM_VIEW) {
        let local = app
            .get_webview("main")
            .ok_or(tauri::Error::WebviewNotFound)?;
        local.show()?;
        if let Ok(current) = team.url() {
            remember_team_route(&mut navigation, &current);
        }
        team.close()?;
        navigation.active = None;
        local.set_focus()?;
    }
    Ok(())
}

#[tauri::command]
pub(crate) async fn open_team_workspace(
    window: WebviewWindow,
    settings: State<'_, TeamSettings>,
    workbench: State<'_, Workbench>,
    views: State<'_, TeamViews>,
    address: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    let address = team_url(&address)?;
    let site = team_site(&address);
    check_team_portal(workbench.http_client(), &site).await?;
    let mut navigation = views.navigation.lock().await;
    if window.get_webview(TEAM_VIEW).is_some() {
        return Err("团队工作台已打开。请先返回本地工作台再切换团队。".into());
    }
    settings.save(&site)?;
    let mut target = site.clone();
    target.set_query(address.query());
    target.set_fragment(address.fragment().or_else(|| {
        navigation
            .routes
            .get(&site)
            .filter(|route| !route.is_empty())
            .map(String::as_str)
    }));
    let position = LogicalPosition::new(0., 0.);
    let error_text = |error: tauri::Error| error.to_string();
    let size = window.inner_size().map_err(error_text)?;
    let window_container = window.get_window("main").ok_or("无法找到 Mantis 主窗口")?;
    let local = window.get_webview("main").ok_or("无法找到本地工作台")?;
    let navigation_site = site.clone();
    let mut builder = WebviewBuilder::new(TEAM_VIEW, WebviewUrl::External(target))
        .auto_resize()
        .on_navigation(move |url| allow_team_navigation(url, &navigation_site))
        .on_new_window(|_, _| NewWindowResponse::Deny);
    let profile = profile_identifier(&site);
    #[cfg(target_os = "macos")]
    {
        builder = if views.persistent_profiles {
            builder.profile_identifier(profile)
        } else {
            // Older WKWebView versions do not honor a profile identifier.
            builder.incognito(true)
        };
    }
    #[cfg(not(target_os = "macos"))]
    {
        let name: String = profile.iter().map(|byte| format!("{byte:02x}")).collect();
        builder = builder.data_directory(views.profile_dir.join(name));
    }
    let team = window_container
        .add_child(builder, position, size)
        .map_err(error_text)?;
    if let Err(error) = local.hide().and_then(|_| team.set_focus()) {
        let _ = local.show();
        let _ = team.close();
        return Err(error.to_string());
    }
    navigation.active = Some(site);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        PortalInfo, TeamNavigation, TeamSettings, WorkbenchCall, allow_team_navigation,
        check_team_portal, profile_identifier, remember_team_route, stored_team_url, team_site,
        team_url, validate_portal,
    };
    use std::fs;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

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

    #[test]
    fn team_portal_connection_checks_mount_version_and_login() {
        let url =
            team_url("https://mantis.example/team/mantis/?debug=true#/execution/runs").unwrap();
        assert_eq!(
            WorkbenchCall::GetTeamPortalConfig
                .request(&stored_team_url(&url))
                .unwrap()
                .url
                .as_str(),
            "https://mantis.example/team/mantis/api/mantis-portal"
        );
        let metadata = |mount: &str, protocol_version, team_session| PortalInfo {
            mount: mount.to_owned(),
            protocol_version,
            team_session,
        };
        assert!(validate_portal(metadata("/team/mantis", Some(1), true), &url).is_ok());
        assert!(validate_portal(metadata("", Some(1), true), &url).is_err());
        assert!(validate_portal(metadata("/team/mantis", Some(2), true), &url).is_err());
        assert!(validate_portal(metadata("/team/mantis", None, true), &url).is_err());
        assert!(validate_portal(metadata("/team/mantis", Some(1), false), &url).is_err());
    }

    #[test]
    fn team_profiles_and_history_are_scoped_to_origin_and_mount() {
        let base = team_site(&team_url("https://example.com/team").unwrap());
        let same = team_site(&team_url("https://example.com/team/?q=transient#route").unwrap());
        let other_port = team_site(&team_url("https://example.com:8443/team/").unwrap());
        let other_mount = team_site(&team_url("https://example.com/another/").unwrap());
        assert_eq!(base, same);
        assert_eq!(profile_identifier(&base), profile_identifier(&same));
        assert_ne!(profile_identifier(&base), profile_identifier(&other_port));
        assert_ne!(profile_identifier(&base), profile_identifier(&other_mount));
        let mut navigation = TeamNavigation {
            active: Some(base.clone()),
            ..Default::default()
        };
        let run =
            team_url("https://example.com/team/?transient=true#/execution/runs/run-42").unwrap();
        remember_team_route(&mut navigation, &run);
        remember_team_route(&mut navigation, &other_mount);
        remember_team_route(&mut navigation, &other_port);
        assert_eq!(navigation.routes.len(), 1);
        assert_eq!(navigation.routes[&base], "/execution/runs/run-42");
        assert!(allow_team_navigation(
            &team_url("https://identity.example/login").unwrap(),
            &base
        ));
        assert!(!allow_team_navigation(
            &team_url("http://127.0.0.1:8080/").unwrap(),
            &base
        ));
        assert!(!allow_team_navigation(
            &team_url("https://tauri.localhost/").unwrap(),
            &base
        ));
    }

    #[test]
    #[ignore = "requires the isolated HTTPS portal from portal-team-tls.py"]
    fn verifies_team_portal_certificate_and_protocol_over_tls() {
        let base = team_url(&std::env::var("MANTIS_TEAM_TEST_HTTPS").unwrap()).unwrap();
        let root = fs::read(std::env::var_os("MANTIS_TEAM_TEST_CA").unwrap()).unwrap();
        let system = crate::execution::Workbench::new(std::path::Path::new(".")).unwrap();
        let fixture = reqwest::Client::builder()
            .no_proxy()
            .add_root_certificate(reqwest::Certificate::from_pem(&root).unwrap())
            .build()
            .unwrap();

        let mut wrong_host = base.clone();
        wrong_host.set_host(Some("localhost")).unwrap();
        let mut future = base.clone();
        future.set_path("/future/");
        tauri::async_runtime::block_on(async {
            let certificate_error = "无法连接团队入口，请核对地址和 TLS 证书";
            assert_eq!(
                check_team_portal(system.http_client(), &base)
                    .await
                    .unwrap_err(),
                certificate_error
            );
            check_team_portal(&fixture, &base).await.unwrap();
            assert_eq!(
                check_team_portal(&fixture, &wrong_host).await.unwrap_err(),
                certificate_error
            );
            assert_eq!(
                check_team_portal(&fixture, &future).await.unwrap_err(),
                "团队工作台协议版本不兼容，请核对桌面端与服务端版本"
            );
        });
    }

    #[test]
    fn probes_the_prefixed_team_configuration_without_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = team_url(&format!(
            "http://{}/team/mantis/",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), "GET /team/mantis/api/mantis-portal HTTP/1.1");
            for header in reader.lines() {
                let header = header.unwrap().to_ascii_lowercase();
                if header.is_empty() {
                    break;
                }
                assert!(!header.starts_with("authorization:"));
                assert!(!header.starts_with("cookie:"));
            }
            let body = r#"{"mount":"/team/mantis","protocol_version":1,"team_session":true}"#;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        tauri::async_runtime::block_on(check_team_portal(&client, &address)).unwrap();
        server.join().unwrap();
    }
}
