// SPDX-License-Identifier: GPL-3.0-only
use tauri::{Manager, Url, WebviewUrl, WebviewWindow, WebviewWindowBuilder};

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
pub(crate) async fn open_team_workspace(
    window: WebviewWindow,
    address: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    let url = team_url(&address)?;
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
    use super::team_url;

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
}
