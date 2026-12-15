// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const inventory = JSON.parse(readFileSync(new URL(
  "../../openspec/changes/port-execution-storage-and-sdk/frontend-api-inventory.json",
  import.meta.url,
), "utf8"));
const frontendOperations = new Set([
  ...inventory.calls.flatMap(row => row[4]),
  ...inventory.typedOperationBindings.flatMap(row => row[1]),
  ...inventory.legacyCompatibilityOperations,
  "finishTeamPortalSignIn",
]);
const routes = inventory.contracts.map(([operation, route]) => {
  const [method, path] = route.split(" ");
  const pattern = path.split(/(\{[^}]+\})/).map(part => {
    if (part === "{path}") return ".+";
    if (part.startsWith("{")) return "[^/]+";
    return part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }).join("");
  return { operation, method, path, shape: new RegExp(`^${pattern}$`) };
});

export function executionRouteAudit(base) {
  const { origin, pathname: mount } = new URL(base);
  const operations = new Set();
  const unexpected = new Set();
  let requests = 0;

  function observe(method, rawUrl) {
    const url = new URL(rawUrl);
    if (url.protocol === "ws:") url.protocol = "http:";
    if (url.protocol === "wss:") url.protocol = "https:";
    if (url.origin !== origin || !url.pathname.startsWith(mount)) return;
    const path = "/" + url.pathname.slice(mount.length);
    if (path.startsWith("/api/mantis-portal/hub/") || path.startsWith("/api/hub/v1/")) return;
    if (!(path.startsWith("/api/") || path === "/mcp" || path === "/execution/mcp")) return;
    requests++;
    const exact = routes.find(route => route.method === method && route.path === path);
    const matches = exact ? [exact] : routes.filter(route => route.method === method && route.shape.test(path));
    if (matches.length !== 1) {
      unexpected.add(`${method} ${path} (matching contracts: ${matches.length})`);
    } else if (!frontendOperations.has(matches[0].operation)) {
      unexpected.add(`${method} ${matches[0].path} (${matches[0].operation} has no frontend entry)`);
    } else {
      operations.add(matches[0].operation);
    }
  }

  return {
    watch(context) {
      context.on("request", request => observe(request.method(), request.url()));
      context.on("page", page => page.on("websocket", socket => observe("GET", socket.url())));
    },
    receipt() {
      assert.ok(requests > 0, "No execution API requests were observed");
      assert.deepEqual([...unexpected].sort(), [], "Execution requests missing from the frontend inventory");
      return { requests, operations: [...operations].sort() };
    },
  };
}
