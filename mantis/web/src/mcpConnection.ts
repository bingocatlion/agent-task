import { invoke } from "@tauri-apps/api/core";
import type { HubCapabilities, HubIdentity, HubProject } from "@mantis/sdk";

export type MCPClient = "Codex" | "Claude Code" | "Cursor";
export type MCPMode = "HTTP" | "stdio";

export const mcpConfigPaths: Record<MCPClient, string> = {
  Codex: ".codex/config.toml",
  "Claude Code": ".mcp.json",
  Cursor: ".cursor/mcp.json",
};

export function hubConnection(base: string) {
  const url = new URL(base);
  const isLoopback =
    url.hostname === "localhost" || url.hostname === "[::1]" || /^127(?:\.\d{1,3}){3}$/u.test(url.hostname);
  const safe = url.protocol === "https:" || (url.protocol === "http:" && isLoopback);
  return {
    base: url.origin,
    safe,
    security: url.protocol === "https:" ? "HTTPS" : isLoopback ? "本机 HTTP" : "需要 HTTPS",
  };
}

export function hubMCPURL(base: string, capabilities: HubCapabilities) {
  if (!capabilities.mcp_path.startsWith("/")) throw new Error("Hub 返回了无效的 MCP 地址。");
  const url = new URL(capabilities.mcp_path, base);
  if (url.origin !== base || url.username || url.password || url.hash || url.search) {
    throw new Error("Hub 返回了无效的 MCP 地址。");
  }
  return url.toString();
}

export function mcpConfig(client: MCPClient, mode: MCPMode, hubURL: string, mcpURL: string, command: string) {
  const args = ["stdio", "-url", hubURL];
  if (client === "Codex") {
    const lines =
      mode === "HTTP"
        ? [`url = ${JSON.stringify(mcpURL)}`, 'bearer_token_env_var = "MANTIS_TOKEN"']
        : [`command = ${JSON.stringify(command)}`, `args = ${JSON.stringify(args)}`, 'env_vars = ["MANTIS_TOKEN"]'];
    return ["[mcp_servers.mantis]", ...lines].join("\n");
  }
  const token = client === "Cursor" ? `\${env:MANTIS_TOKEN}` : `\${MANTIS_TOKEN}`;
  const mantis =
    mode === "HTTP"
      ? { type: "http", url: mcpURL, headers: { Authorization: `Bearer ${token}` } }
      : { type: "stdio", command, args, env: { MANTIS_TOKEN: token } };
  return JSON.stringify({ mcpServers: { mantis } }, null, 2);
}

type MCPReply = { status: number; body: string; session?: string };

type MCPEnvelope<T> = { jsonrpc?: string; id?: number; result?: T; error?: { code?: number } };
type ToolResult<T> = { isError?: boolean; structuredContent?: { data?: T } };
type ToolList = { tools: { name: string }[]; nextCursor?: string };

export async function probeMCP(
  endpoint: string,
  desktop: boolean,
  token: string,
  expected: { agentID: string; project: string; scope?: HubIdentity["scope"]; reviewer: boolean },
  signal: AbortSignal,
) {
  if (!/^[!-~]{1,512}$/u.test(token)) throw new Error("请输入有效的 Agent Token。");
  let protocol = "2025-06-18";
  let session = "";
  let counter = 0;

  async function send<T>(method: string, params: object = {}, notification = false): Promise<T | undefined> {
    signal.throwIfAborted();
    const id = ++counter;
    const body = JSON.stringify({ jsonrpc: "2.0", ...(notification ? {} : { id }), method, params });
    let reply: MCPReply;
    if (desktop) {
      reply = await invoke<MCPReply>("local_mcp_probe", { body, token, protocol, session });
    } else {
      const headers = new Headers({
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
        Authorization: `Bearer ${token}`,
        "MCP-Protocol-Version": protocol,
      });
      if (session) headers.set("Mcp-Session-Id", session);
      const response = await fetch(endpoint, {
        method: "POST",
        headers,
        body,
        signal,
        redirect: "error",
        cache: "no-store",
      });
      reply = {
        status: response.status,
        body: await response.text(),
        session: response.headers.get("Mcp-Session-Id") ?? undefined,
      };
    }
    signal.throwIfAborted();
    if (reply.status === 401 || reply.status === 403) throw new Error("凭证无效、已过期或已撤销。");
    if (reply.status < 200 || reply.status >= 300) throw new Error(`Hub MCP 请求失败，状态码 ${reply.status}。`);
    session = reply.session ?? session;
    if (notification) return;
    let envelope: MCPEnvelope<T>;
    try {
      envelope = JSON.parse(reply.body) as MCPEnvelope<T>;
    } catch {
      throw new Error("Hub MCP 返回了无效响应。");
    }
    if (envelope.error || envelope.jsonrpc !== "2.0" || envelope.id !== id || envelope.result === undefined) {
      throw new Error("Hub MCP 未完成只读检查。");
    }
    return envelope.result;
  }

  const hello = await send<{ protocolVersion: string }>("initialize", {
    protocolVersion: protocol,
    capabilities: {},
    clientInfo: { name: "mantis-web-connection-check", version: "1.0.0" },
  });
  if (!hello?.protocolVersion) throw new Error("Hub 未返回 MCP 协议版本。");
  protocol = hello.protocolVersion;
  await send("notifications/initialized", {}, true);

  const identity = await send<ToolResult<HubIdentity>>("tools/call", { name: "whoami", arguments: {} });
  const current = identity?.structuredContent?.data;
  if (
    !current ||
    identity.isError ||
    current.owner ||
    current.agent_id !== expected.agentID ||
    current.project !== expected.project ||
    current.scope !== expected.scope ||
    Boolean(current.reviewer) !== expected.reviewer
  ) {
    throw new Error("凭证与所选项目或身份不一致。");
  }
  const projects = await send<ToolResult<HubProject[]>>("tools/call", { name: "list_projects", arguments: {} });
  const visible = projects?.structuredContent?.data;
  if (projects?.isError || !Array.isArray(visible) || !visible.some((item) => item.id === expected.project)) {
    throw new Error("凭证无法读取所选项目。");
  }
  let cursor: string | undefined;
  const discovered = new Set<string>();
  for (let page = 0; page < 16; page++) {
    const list: ToolList | undefined = await send<ToolList>("tools/list", cursor ? { cursor } : {});
    if (!Array.isArray(list?.tools)) throw new Error("Hub 未返回 MCP 工具清单。");
    for (const item of list.tools) discovered.add(item.name);
    cursor = list.nextCursor;
    if (!cursor) return { tools: discovered.size, protocol };
  }
  throw new Error("Hub MCP 工具清单过大。");
}
