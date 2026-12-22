// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useMemo, useState, useSyncExternalStore } from "react";
import { invoke } from "@tauri-apps/api/core";
import { createActionInboxController } from "./actionInbox";
import type { ActionInboxScope, ActionInboxSnapshot } from "./actionInbox";
import { workbenchActionInboxExecution } from "./actionInboxAdapter";
import { executionApi } from "./execution/api";
import { embeddedExecution, executionTransferSignal, subscribeExecutionIdentity } from "./execution/desktop";
import type { DesktopConnection } from "./execution/desktop";
import { useQuery } from "./execution/query";
import { baseAddress } from "./execution/routes";
import { readPortalConfig, teamPortal } from "./portal";
import { newRequestID } from "./taskPresentation";

export type InboxController = ReturnType<typeof createActionInboxController>;
type InboxHub = Parameters<typeof createActionInboxController>[0]["hub"];
type ExecutionScope = NonNullable<ActionInboxScope["execution"]>;

function sameScope(a: ActionInboxScope | null | undefined, b: ActionInboxScope | null) {
  return !!a && !!b && a.project === b.project && a.hubSessionKey === b.hubSessionKey &&
    a.execution?.address === b.execution?.address && a.execution?.sessionKey === b.execution?.sessionKey &&
    a.execution?.actorId === b.execution?.actorId &&
    a.execution?.projectId === b.execution?.projectId;
}

export function useActionInbox(hub: InboxHub | null, project: string, available: boolean, hubConnectionRevision: number) {
  const hubSessionKey = useMemo(() => newRequestID("inbox-hub"), [hub, hubConnectionRevision]);
  const controller = useMemo(() => hub ? createActionInboxController({
    hub, execution: embeddedExecution || teamPortal ? workbenchActionInboxExecution() : undefined,
  }) : undefined, [hub, hubSessionKey]);
  useEffect(() => () => { void controller?.setScope(null).catch(() => undefined); }, [controller]);

  const executionSignal = useSyncExternalStore(subscribeExecutionIdentity, executionTransferSignal);
  const webEpoch = useMemo(() => newRequestID("inbox-execution"), [executionSignal]);
  const enabled = Boolean(available && hub && project);
  const connection = useQuery(useCallback(async (signal: AbortSignal): Promise<ExecutionScope | undefined> => {
    if (!enabled) return;
    if (embeddedExecution) {
      const native = await invoke<DesktopConnection>("execution_connection");
      const address = baseAddress(native.address ?? "");
      if (address && native.session !== undefined) return { address, sessionKey: native.session };
    } else if (teamPortal) {
      const [config, session] = await Promise.all([readPortalConfig(signal), executionApi.session({ signal })]);
      const address = baseAddress(config.execution_site);
      if (address && session.user && !session.user.isGuest) return {
        address, sessionKey: `${webEpoch}:${session.user.id}`, actorId: session.user.id,
      };
    }
  }, [enabled, webEpoch]), enabled && (embeddedExecution || teamPortal) ? 5000 : 0);

  const [choice, setChoice] = useState<{ scope: string; projectId: string }>();
  const address = connection.value?.address;
  const executionSession = connection.value?.sessionKey;
  const actorId = connection.value?.actorId;
  const targetScope = JSON.stringify([hubSessionKey, project, address, executionSession, actorId]);
  const projectId = choice?.scope === targetScope ? choice.projectId : undefined;
  const selectExecutionProject = (id: string) => setChoice({ scope: targetScope, projectId: id });

  const scope = useMemo<ActionInboxScope | null>(() => enabled ? {
    project, hubSessionKey,
    execution: address && executionSession !== undefined ? { address, sessionKey: executionSession, actorId, projectId } : undefined,
  } : null, [enabled, project, hubSessionKey, address, executionSession, actorId, projectId]);
  useEffect(() => { if (controller) void controller.setScope(scope).catch(() => undefined); }, [controller, scope]);

  const subscribe = useCallback((listener: () => void) => controller?.subscribe(listener) ?? (() => undefined), [controller]);
  const snapshot = useCallback((): ActionInboxSnapshot | undefined => controller?.getSnapshot(), [controller]);
  const state = useSyncExternalStore(subscribe, snapshot);
  return {
    hubSessionKey, controller, scope, state: sameScope(state?.scope, scope) ? state : undefined,
    selectExecutionProject, retryExecutionConnection: connection.refresh,
  };
}
