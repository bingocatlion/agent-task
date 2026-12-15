// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useState } from "react";
import { fetchAssistantAttachment, fetchRunArtifact, isAssistantAttachment, isRunArtifact } from "./assistant-sdk.js";
import { chatPath } from "./chat-location.js";

const servicePath = /^\/(?:api|mcp)(?:\/|$)/i;

// The SDK receives an unprefixed contract path. Public resources can still
// use browser URLs, but unrecognized same-origin API URLs stay inert.
export function classifyChatFile(path) {
  if (!path) return { kind: "public", path };
  let address;
  try {
    address = new URL(path, window.location.href);
  } catch {
    return { kind: "unsupported" };
  }
  if (!["http:", "https:", "blob:", "data:"].includes(address.protocol)) {
    return { kind: "unsupported" };
  }
  if (address.origin === location.origin) {
    const mount = chatPath("/");
    const pathname = address.pathname.startsWith(mount)
      ? address.pathname.slice(mount.length - 1) : address.pathname;
    const route = pathname + address.search;
    if (!address.hash) {
      if (isAssistantAttachment(route)) return { kind: "attachment", path: route };
      if (isRunArtifact(route)) return { kind: "artifact", path: route };
    }
    const decoded = address.pathname.replace(/%[\da-f]{2}/gi, byte =>
      String.fromCharCode(Number.parseInt(byte.slice(1), 16)));
    if (servicePath.test(decoded) ||
        (decoded.startsWith(mount) && servicePath.test(decoded.slice(mount.length - 1)))) {
      return { kind: "unsupported" };
    }
  }
  return { kind: "public", path };
}

export async function openAttachmentFile(path, signal) {
  const reply = await fetchAssistantAttachment(path, signal);
  if (!reply.ok) {
    const body = await reply.json().catch(() => null);
    throw new Error(body?.error || `文件读取失败（${reply.status}）`);
  }
  return reply;
}

export async function openArtifactFile(path, signal) {
  const target = classifyChatFile(path);
  if (target.kind === "attachment") return openAttachmentFile(target.path, signal);
  if (target.kind === "artifact") return fetchRunArtifact(target.path, signal);
  if (target.kind === "unsupported") throw new Error("不支持此产物接口。");
  return fetch(path, { signal, redirect: "error" });
}

export function useAttachmentImage(path) {
  const target = classifyChatFile(path);
  const loadBlob = target.kind === "attachment" || target.kind === "artifact";
  const [image, setImage] = useState(null);
  useEffect(() => {
    if (!loadBlob) return;
    const request = new AbortController();
    let url;
    void openArtifactFile(path, request.signal)
      .then(reply => reply.blob())
      .then(blob => {
        if (request.signal.aborted) return;
        url = URL.createObjectURL(blob);
        setImage({ path, src: url });
      })
      .catch(() => {
        if (!request.signal.aborted) setImage({ path, failed: true });
      });
    return () => {
      request.abort();
      if (url) URL.revokeObjectURL(url);
    };
  }, [loadBlob, path]);
  if (!loadBlob) return { src: target.path, failed: target.kind === "unsupported" };
  return image?.path === path ? image : {};
}
