// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useState } from "react";

export const sections = ["projects", "issues", "workflows", "runs", "approvals", "admin"] as const;
export type Section = typeof sections[number];
export type Route = { section: Section; id: string; project: string; };

export function parseRoute(hash: string): Route {
  const [path, query] = hash.replace(/^#\/?/, "").split("?", 2);
  const [first, key] = path.split("/");
  let id = "";
  try {
    const decoded = decodeURIComponent(key ?? "");
    if (decoded && decoded !== "." && decoded !== ".." && !/[\/\\\u0000-\u001f]/u.test(decoded)) id = decoded;
  } catch { /* Malformed links open the section list. */ }
  return {
    section: sections.find(section => section === first) ?? "projects",
    id,
    project: new URLSearchParams(query).get("project") ?? "",
  };
}

export function routeHref(section: Section, id = "", project = "") {
  const query = project ? "?" + new URLSearchParams({ project }) : "";
  return `#/${section}${id ? "/" + encodeURIComponent(id) : ""}${query}`;
}

export function muiRunHref(legacy: string, id: string, project = "") {
  try {
    const url = new URL(legacy);
    if (!(url.protocol === "https:" || url.protocol === "http:") || url.username || url.password) return undefined;
    const reference = parseRoute(url.hash);
    if (reference.section !== "runs" || reference.id !== id) return undefined;
    url.pathname = url.pathname.replace(/\/+$/, "") + "/execution/";
    url.search = "";
    url.hash = routeHref("runs", id, project);
    return url.href;
  } catch { return undefined; }
}

export function legacyHref(route: Route) {
  if (route.section === "admin") {
    const routes: Record<string, string> = {
      runners: "runners", sandboxes: "sandboxes", agents: "agents", rules: "rules", skills: "skills", mcp: "mcp",
      settings: "settings", models: "settings/executors", credentials: "projectCredentials", tokens: "settings",
      access: "projects", bots: "bots", knowledge: "knowledge", collaboration: "collaboration",
      integrations: "settings", schedules: "aiSchedules", evolution: "evolution", observability: "observability",
      usage: "observability", "platform-access": "platform", platform: "platform",
    };
    return "/?mantisLegacy=1#/" + (Object.hasOwn(routes, route.id) ? routes[route.id] : "runners");
  }
  if (route.section === "issues" && route.id) {
    return "/?mantisLegacy=1&issueId=" + encodeURIComponent(route.id) + "#/issues";
  }
  if (route.section === "approvals" && route.id) {
    return "/?mantisLegacy=1#/runs/" + encodeURIComponent(route.id);
  }
  if (route.section === "workflows") return route.id ? "/?mantisLegacy=1#/flow/" + encodeURIComponent(route.id) : "/?mantisLegacy=1#/sops";
  const section = route.section === "projects" && route.id ? "projects/" + encodeURIComponent(route.id) : route.section;
  const run = route.section === "runs" && route.id ? "/" + encodeURIComponent(route.id) : "";
  return `/?mantisLegacy=1#/${section}${run}`;
}

export function useRoute() {
  const [route, update] = useState(() => parseRoute(location.hash));
  useEffect(() => {
    const changed = () => update(parseRoute(location.hash));
    window.addEventListener("hashchange", changed);
    return () => window.removeEventListener("hashchange", changed);
  }, []);
  return route;
}
