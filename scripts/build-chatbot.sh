#!/usr/bin/env bash
# Reproducible frontend build; must finish before any Go embedding/build starts.
set -euo pipefail
chat_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$chat_root"
node -e 'if (+process.versions.node.split(".")[0] < 22) { console.error("Chatbot build requires Node >= 22"); process.exit(1) }'
npm --prefix chatbot ci --include=dev --no-audit --no-fund
npm --prefix mantis/web run build:wasm
# Tests import src; Vite only writes web/native-chat. Run them together.
status=0
npm --prefix chatbot --ignore-scripts test &
test_pid=$!
npm --prefix chatbot --ignore-scripts run build &
build_pid=$!
wait "$test_pid" || status=$?
wait "$build_pid" || status=$?
exit "$status"
