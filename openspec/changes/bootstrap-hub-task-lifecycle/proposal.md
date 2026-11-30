## Why

Distribute OpenSpec work across external Agents and keep task state, plans, handoff context, and project memory available across sessions and machines.

## What Changes

- Ship a standalone Go Hub on SQLite with authenticated REST, Streamable HTTP MCP, and a stdio bridge.
- Implement the 16 Agent Task Hub scenarios during Phase 1, including planning, asynchronous review, task-file writeback, shared documents, rules, credentials, and memory backup.
- Deliver a React and MUI administration app for browsers and a Tauri desktop bundle with the same interface.
- Add native Rust and TypeScript SDK support in the LoopForge checkout.

## Capabilities

### New Capabilities

- `hub-task-lifecycle`: task planning, presence, atomic leases, resumable execution, review, source synchronization, and scoped project collaboration.

### Modified Capabilities

None.

## Impact

The standalone `mantis/` module serves Mantis independently of the upstream workflows. Integrating LoopForge account authentication and platform scheduling, additional database drivers, and tenant administration follows Phase 1.
