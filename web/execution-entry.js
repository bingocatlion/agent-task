// SPDX-License-Identifier: GPL-3.0-only
(() => {
  const url = new URL(location.href);
  if (url.pathname !== "/" && url.pathname !== "/index.html") return;
  if (url.searchParams.get("mantisLegacy") === "1") return;
  const rollout = document.currentScript.dataset.rollout;
  if (!rollout) return;
  const stages = new Set(rollout.split(","));
  const legacy = () => {
    url.searchParams.set("mantisLegacy", "1");
    location.replace(url.pathname + url.search + url.hash);
  };
  const normalized = url.hash.replace(/^#\/?/, "");
  const question = normalized.indexOf("?");
  const fragment = question === -1 ? normalized : normalized.slice(0, question);
  const query = question === -1 ? "" : normalized.slice(question + 1);
  const parts = fragment.split("/");
  if (parts.length > 2 || (parts.length === 2 && !parts[1])) return legacy();
  const [page, encodedId] = parts;
  const scope = new URLSearchParams(query);
  if ([...scope.keys()].some(key => key !== "project")) return legacy();
  if ([...url.searchParams.keys()].some(key => key !== "code" && key !== "projectId" &&
    (key !== "issueId" || page !== "issues"))) return legacy();

  const validSegment = value => value && value !== "." && value !== ".." && !/[/\\\x00-\x1f\x7f]/.test(value);
  let id = "";
  try {
    id = encodedId ? decodeURIComponent(encodedId) : url.searchParams.get("issueId") || "";
  } catch {
    return legacy();
  }
  if (id && !validSegment(id)) return legacy();

  let destination;
  if (stages.has("core")) {
    if (page === "" || (page === "projects" && id !== "new")) destination = "projects";
    if (page === "issues" || page === "runs") destination = page;
  }
  if (stages.has("workbench")) {
    if ((!id && (page === "sops" || page === "playbooks")) || (page === "flow" && id)) destination = "workflows";
  }
  if (!id && stages.has("admin")) {
    const admin = {
      runners: "runners", sandboxes: "sandboxes", assets: "sandboxes", dockerfiles: "sandboxes", environments: "sandboxes",
      agents: "agents", rules: "rules", skills: "skills", mcp: "mcp", settings: "settings", management: "settings",
      projectCredentials: "credentials", bots: "bots", knowledge: "knowledge", aiSchedules: "schedules",
      evolution: "evolution", observability: "observability", platform: "platform",
    };
    if (Object.hasOwn(admin, page)) destination = "admin/" + admin[page];
  }
  if (!destination) return legacy();

  let project = scope.get("project") || url.searchParams.get("projectId") || "";
  if (destination === "projects" && id) project ||= id;
  if (!project) {
    try { project = localStorage.getItem("agentflow.activeProject") || ""; }
    catch { /* A partitioned or disabled store leaves the view unscoped. */ }
  }
  const nextScope = validSegment(project) ? "?" + new URLSearchParams({ project }) : "";
  const code = url.searchParams.get("code");
  const callback = code ? "?" + new URLSearchParams({ code }) : "";
  location.replace("/execution/" + callback + "#/" + destination + (id ? "/" + encodeURIComponent(id) : "") + nextScope);
})();
