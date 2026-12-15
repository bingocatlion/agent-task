// SPDX-License-Identifier: GPL-3.0-only
use crate::execution::assistant::AssistantCall;
use crate::execution::connections::ConnectionsCall;
use crate::execution::workspace::WorkspaceCall;
use crate::execution::{ExecutionFileUpload, WorkbenchCall};
use crate::execution_routes::Operation;
use crate::hub_workbench::HubWorkbenchCall;
use url::Url;
use wasm_bindgen::{JsCast, JsValue, prelude::wasm_bindgen};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    AbortSignal, File, FormData, Request, RequestCache, RequestCredentials, RequestInit,
    RequestMode, RequestRedirect, Response,
};

/// Open an execution request using the browser's current HttpOnly session.
/// The browser's response stream remains bound to the supplied abort signal.
#[wasm_bindgen(js_name = fetchExecutionOperation)]
pub async fn fetch_execution_operation(
    base: &str,
    call: &str,
    signal: AbortSignal,
) -> Result<Response, JsValue> {
    let (window, base) = same_origin_base(base)?;
    let call: WorkbenchCall = serde_json::from_str(call)
        .map_err(|_| JsValue::from_str("Invalid execution operation."))?;
    let compiled = call
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    send(
        &window,
        &compiled.url,
        compiled.method,
        compiled.accept,
        compiled.range.as_deref(),
        compiled.body.as_deref(),
        compiled.prefer_async,
        compiled.no_store,
        compiled.operation_headers(),
        None,
        signal,
    )
    .await
}

#[wasm_bindgen(js_name = runBrowserStreamHref)]
pub fn run_browser_stream_href(base: &str, run_id: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    let (_, mut url) = Operation::StreamRunBrowser
        .bind(&base, Some(run_id), None)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|_| JsValue::from_str("Invalid browser stream address."))?;
    Ok(url.into())
}

/// Dispatch a run workspace release during pagehide while the document is live.
#[wasm_bindgen(js_name = releaseExecutionWorkspace)]
pub fn release_execution_workspace(
    base: &str,
    run_id: &str,
    signal: AbortSignal,
) -> Result<js_sys::Promise, JsValue> {
    let (window, base) = same_origin_base(base)?;
    let release = WorkbenchCall::Workspace {
        run_id: run_id.into(),
        call: WorkspaceCall::Release,
    }
    .request(&base)
    .map_err(|error| JsValue::from_str(&error.to_string()))?;
    let options = request_options(release.method, false, &signal);
    js_sys::Reflect::set(&options, &"keepalive".into(), &true.into())?;
    let request = Request::new_with_str_and_init(release.url.as_str(), &options)?;
    request.headers().set("Accept", release.accept)?;
    Ok(window.fetch_with_request(&request))
}

/// Send selected execution asset files or an assistant attachment as multipart.
#[wasm_bindgen(js_name = uploadExecutionAssetFiles)]
pub async fn upload_execution_asset_files(
    base: &str,
    call: &str,
    files: js_sys::Array<File>,
    signal: AbortSignal,
) -> Result<Response, JsValue> {
    let (window, base) = same_origin_base(base)?;
    let upload: ExecutionFileUpload =
        serde_json::from_str(call).map_err(|_| JsValue::from_str("Invalid asset upload."))?;
    let upload = upload
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    if files.length() as usize != upload.files.len() {
        return Err(JsValue::from_str(
            "Asset upload does not match the selected files.",
        ));
    }
    let form = FormData::new()?;
    for (index, part) in upload.files.iter().enumerate() {
        let file = JsValue::from(files.get(index as u32))
            .dyn_into::<File>()
            .map_err(|_| JsValue::from_str("Invalid asset file."))?;
        if file.size() != part.size as f64 || file.name() != part.name {
            return Err(JsValue::from_str(
                "Asset upload does not match the selected files.",
            ));
        }
        form.append_with_blob_and_filename(part.field, &file, part.name)?;
        if let Some(path) = part.path {
            form.append_with_str("paths", path)?;
        }
    }
    if let Some(project) = upload.project {
        form.append_with_str("projectId", project)?;
    }
    let options = request_options(upload.method, false, &signal);
    options.set_body_opt_form_data(Some(&form));
    let request = Request::new_with_str_and_init(upload.url.as_str(), &options)?;
    request.headers().set("Accept", "application/json")?;
    JsFuture::from(window.fetch_with_request(&request))
        .await?
        .dyn_into()
}

/// Compile a binary or text download while leaving file handling to the browser.
#[wasm_bindgen(js_name = executionDownloadHref)]
pub fn execution_download_href(base: &str, call: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    let call: WorkbenchCall =
        serde_json::from_str(call).map_err(|_| JsValue::from_str("Invalid execution download."))?;
    if !matches!(
        call,
        WorkbenchCall::DownloadRunLogs { .. }
            | WorkbenchCall::GetRunArtifact { range: None, .. }
            | WorkbenchCall::DownloadAssetFile { .. }
    ) {
        return Err(JsValue::from_str("Expected an execution download."));
    }
    let request = call
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    Ok(request.url.into())
}

/// Resolve a cacheable, same-origin avatar URL for a lazy browser image.
#[wasm_bindgen(js_name = employeePhotoHref)]
pub fn employee_photo_href(base: &str, size: u16, login_name: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    let call = WorkbenchCall::GetEmployeePhoto {
        size,
        login_name: login_name.to_owned(),
    };
    let request = call
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    Ok(request.url.into())
}

/// Compile the same-origin entry to the configured Gongfeng authorization provider.
#[wasm_bindgen(js_name = gongfengAuthorizationHref)]
pub fn gongfeng_authorization_href(base: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    let request = WorkbenchCall::Connections {
        call: ConnectionsCall::StartGongfengAuthorization,
    }
    .request(&base)
    .map_err(|error| JsValue::from_str(&error.to_string()))?;
    Ok(request.url.into())
}

/// Resolve the team gateway sign-in entry without requesting the provider.
#[wasm_bindgen(js_name = teamPortalSignInHref)]
pub fn team_portal_sign_in_href(base: &str, destination: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    crate::execution::team_portal_sign_in_url(&base, destination)
        .map(Into::into)
        .map_err(|error| JsValue::from_str(&error.to_string()))
}

/// Resolve an assistant event URL for the browser's EventSource.
#[wasm_bindgen(js_name = assistantGenerationHref)]
pub fn assistant_generation_href(base: &str, session_id: &str) -> Result<String, JsValue> {
    let (_, base) = same_origin_base(base)?;
    let call = WorkbenchCall::Assistant {
        call: AssistantCall::WatchGeneration {
            session_id: session_id.to_owned(),
        },
    };
    let request = call
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    Ok(request.url.into())
}

/// Open a Hub operation below the current portal prefix or the standalone Hub origin.
#[wasm_bindgen(js_name = fetchHubWorkbenchOperation)]
pub async fn fetch_hub_workbench_operation(
    base: &str,
    call: &str,
    scope: Option<String>,
    bearer: Option<String>,
    signal: AbortSignal,
) -> Result<Response, JsValue> {
    let (window, base) = same_origin_base(base)?;
    let call: HubWorkbenchCall =
        serde_json::from_str(call).map_err(|_| JsValue::from_str("Invalid Hub operation."))?;
    if scope
        .as_deref()
        .zip(call.project())
        .is_some_and(|(allowed, project)| allowed != project)
    {
        return Err(JsValue::from_str(
            "Hub project does not match the current workspace.",
        ));
    }
    if bearer.as_deref().is_some_and(|value| {
        value.is_empty() || !value.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
    }) {
        return Err(JsValue::from_str("Invalid Hub credential."));
    }
    let compiled = call
        .request(&base)
        .map_err(|error| JsValue::from_str(&error.to_string()))?;
    send(
        &window,
        &compiled.url,
        compiled.method,
        "application/json",
        None,
        compiled.body.as_deref(),
        false,
        false,
        [],
        bearer.as_deref(),
        signal,
    )
    .await
}

fn same_origin_base(base: &str) -> Result<(web_sys::Window, Url), JsValue> {
    let window =
        web_sys::window().ok_or_else(|| JsValue::from_str("Mantis requires a browser window."))?;
    let origin = window.location().origin()?;
    let base = Url::parse(base).map_err(|_| JsValue::from_str("Invalid execution address."))?;
    if base.origin().ascii_serialization() != origin
        || base.query().is_some()
        || base.fragment().is_some()
        || !base.username().is_empty()
        || base.password().is_some()
        || !matches!(base.scheme(), "http" | "https")
    {
        return Err(JsValue::from_str(
            "Mantis requires the current browser origin.",
        ));
    }
    Ok((window, base))
}

async fn send<'a>(
    window: &web_sys::Window,
    url: &Url,
    method: &str,
    accept: &str,
    range: Option<&str>,
    body: Option<&str>,
    prefer_async: bool,
    no_store: bool,
    operation_headers: impl IntoIterator<Item = (&'static str, &'a str)>,
    bearer: Option<&str>,
    signal: AbortSignal,
) -> Result<Response, JsValue> {
    let options = request_options(method, bearer.is_some(), &signal);
    if no_store {
        options.set_cache(RequestCache::NoStore);
    }
    if let Some(body) = body {
        options.set_body(&JsValue::from_str(body));
    }
    let request = Request::new_with_str_and_init(url.as_str(), &options)?;
    let headers = request.headers();
    headers.set("Accept", accept)?;
    if let Some(range) = range {
        headers.set("Range", range)?;
    }
    if body.is_some() {
        headers.set("Content-Type", "application/json")?;
    }
    if prefer_async {
        headers.set("Prefer", "respond-async")?;
    }
    for (name, value) in operation_headers {
        headers.set(name, value)?;
    }
    if let Some(bearer) = bearer {
        headers.set("Authorization", &format!("Bearer {bearer}"))?;
    }
    JsFuture::from(window.fetch_with_request(&request))
        .await?
        .dyn_into()
}

fn request_options(method: &str, with_bearer: bool, signal: &AbortSignal) -> RequestInit {
    let options = RequestInit::new();
    options.set_method(method);
    options.set_credentials(if with_bearer {
        RequestCredentials::Omit
    } else {
        RequestCredentials::SameOrigin
    });
    options.set_mode(RequestMode::SameOrigin);
    options.set_redirect(RequestRedirect::Error);
    options.set_signal(Some(signal));
    options
}
