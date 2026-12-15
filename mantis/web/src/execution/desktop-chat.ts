// SPDX-License-Identifier: GPL-3.0-only
import { readServerEvents } from "@mantis/sdk";
import {
  executionAssetUpload, executionOperation, executionSaveAttachment, executionSaveOpenFile,
  executionStreamOperation, executionTransferSignal,
} from "./desktop";

function desktopChatTransport(scope: AbortSignal) {
  function signal(request?: AbortSignal) {
    return executionTransferSignal(request ? AbortSignal.any([scope, request]) : scope);
  }
  return {
    operation(call: object, request?: AbortSignal) {
      return executionOperation(call, signal(request));
    },
    uploadAttachment(projectId: string, file: File, request: AbortSignal) {
      return executionAssetUpload({ projectId, file: { name: file.name, size: file.size } }, [file], signal(request));
    },
    readFile(call: object, request: AbortSignal) {
      return executionStreamOperation(call, signal(request));
    },
    saveRunArtifact(call: object, filename: string, request: AbortSignal) {
      return executionSaveOpenFile(call, signal(request), filename);
    },
    saveAttachment(attachmentId: string, sessionId: string | undefined, filename: string, request: AbortSignal) {
      return executionSaveAttachment(attachmentId, sessionId, filename, signal(request));
    },
    async watch(sessionId: string, receive: (data: string) => void, request: AbortSignal) {
      const response = await executionStreamOperation({
        operation: "assistant", call: { action: "watchGeneration", sessionId },
      } as const, signal(request));
      for await (const frame of readServerEvents(response)) {
        if (frame.event === "generation") receive(frame.data);
      }
    },
  };
}

declare global {
  interface Window {
    mantisDesktopChat?: (viewer: Window) => ReturnType<typeof desktopChatTransport> | undefined;
  }
}

const views = new WeakMap<Window, ReturnType<typeof desktopChatTransport>>();

export function registerDesktopChat(frame: HTMLIFrameElement) {
  const viewer = frame.contentWindow;
  if (!viewer) return;
  const scope = new AbortController();
  views.set(viewer, desktopChatTransport(scope.signal));
  window.mantisDesktopChat = caller => views.get(caller);
  return () => {
    scope.abort();
    views.delete(viewer);
  };
}
