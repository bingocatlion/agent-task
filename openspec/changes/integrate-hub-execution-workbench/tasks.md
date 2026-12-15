## 1. Same-window integration

- [x] 1.1 Mount the shared MUI workbench under the desktop Hub shell.
- [x] 1.2 Read the authorized execution project mapping on each Hub backend.
- [x] 1.3 Bind run navigation to the execution address, project and dispatch receipt.
- [x] 1.4 Add native execution credentials and project-bound Agent dispatch credentials.
- [x] 1.5 Preserve the desktop dispatch command across reload and reuse its original request ID.
- [x] 1.6 Verify two-project scope, dispatch replay, real Codex approval, read-only rejection and tasks.md writeback using the workbench browser harness and real Go services.
- [x] 1.7 Build and ad-hoc sign the macOS app and verify that its main WebView starts the isolated Hub sidecar.
- [x] 1.8 Exercise the complete browser-harness workflow through macOS WKWebView and native credential commands.

The browser harness simulates Tauri IPC. It uses the real Go services and Codex Runner. The packaged-app check covers cold startup and its native Hub connection.

The macOS WKWebView uses real native IPC and a local Codex Runner. The [acceptance record](../deliver-mantis-execution-desktop-web/verification.md) includes the dispatch, run and checklist evidence.
