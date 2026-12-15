## Why

Local Hub tasks and platform execution currently open in separate windows. The user needs one project context from task dispatch through node approval and back to the original Hub review.

## What Changes

- Render the existing execution workbench in the main desktop WebView.
- Resolve execution scope from the active Hub project's enabled bindings.
- Keep the personal execution session, project dispatch credential, and Hub service credential separate.
- Link a Hub task and a run through their verified dispatch receipt.
- Preserve the standalone browser execution entry.

## Capabilities

### New Capabilities

- `mantis-desktop-execution`

## Impact

Hub dispatch read API, Mantis desktop commands, execution pages and the existing Runner acceptance harness.
