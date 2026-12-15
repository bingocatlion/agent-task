// SPDX-License-Identifier: GPL-3.0-only
const chatRoot = /\/chatbot\/(?:index\.html)?$/;
const prefix = chatRoot.test(location.pathname) ? location.pathname.replace(chatRoot, "") : "";
const query = new URLSearchParams(location.search);

export const chatAPIBase = location.origin + prefix;
export const fixedProject = query.get("embedded") === "1" ? query.get("projectId") || "" : "";
export const desktopChat = query.get("platform") === "desktop";
export const teamChat = query.get("platform") === "team";

export function nativeChatTransport() {
  if (!desktopChat) return;
  const transport = window.parent.mantisDesktopChat?.(window);
  if (!transport) throw new Error("执行连接不可用，请返回执行工作台重试。");
  return transport;
}

export function chatPath(path) {
  if (!path?.startsWith("/") || path.startsWith("//")) return path;
  return prefix + path;
}

export function projectChatPath(path) {
  if (!fixedProject) return path;
  return path + (path.includes("?") ? "&" : "?") +
    new URLSearchParams({ projectId: fixedProject });
}
