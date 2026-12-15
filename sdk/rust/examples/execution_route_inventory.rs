// SPDX-License-Identifier: GPL-3.0-only
use mantis_sdk::execution::{ExecutionFileUpload, WorkbenchCall, team_portal_sign_in_url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

#[derive(Deserialize)]
#[serde(tag = "transport", content = "input", rename_all = "camelCase")]
enum Fixture {
    Call(Value),
    Upload(Value),
    PortalSignIn(String),
}

#[derive(Serialize)]
struct ResolvedRoute {
    selector: String,
    method: &'static str,
    path: String,
}

fn resolve(base: &Url, name: String, fixture: Fixture) -> Result<ResolvedRoute, String> {
    let (method, url) = match fixture {
        Fixture::Call(value) => {
            let call: WorkbenchCall =
                serde_json::from_value(value).map_err(|err| err.to_string())?;
            let request = call.request(base).map_err(|err| err.to_string())?;
            (request.method, request.url)
        }
        Fixture::Upload(value) => {
            let call: ExecutionFileUpload =
                serde_json::from_value(value).map_err(|err| err.to_string())?;
            let request = call.request(base).map_err(|err| err.to_string())?;
            (request.method, request.url)
        }
        Fixture::PortalSignIn(destination) => (
            "GET",
            team_portal_sign_in_url(base, &destination).map_err(|err| err.to_string())?,
        ),
    };
    if url.origin() != base.origin() {
        return Err("execution route escaped the deployment origin".into());
    }
    let path = url
        .path()
        .strip_prefix(base.path().trim_end_matches('/'))
        .filter(|path| path.starts_with('/'))
        .ok_or("execution route escaped the deployment prefix")?;
    Ok(ResolvedRoute {
        selector: name,
        method,
        path: path.into(),
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base = Url::parse("https://example.invalid/team/mantis/")?;
    let rows: Vec<(String, Fixture)> = serde_json::from_reader(std::io::stdin().lock())?;
    let mut routes = Vec::with_capacity(rows.len());
    for (selector, fixture) in rows {
        routes.push(
            resolve(&base, selector.clone(), fixture)
                .map_err(|err| format!("{selector}: {err}"))?,
        );
    }
    serde_json::to_writer(std::io::stdout().lock(), &routes)?;
    Ok(())
}
