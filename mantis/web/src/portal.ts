// SPDX-License-Identifier: GPL-3.0-only
import type { HubProject } from "@mantis/sdk";
import { executionJson, webBinding } from "./execution/sdk";
import { teamPortal, webBase } from "./portal-location";
export { teamPortal, webBase } from "./portal-location";

// Keep in sync with the portal server and the native team connection preflight.
export const teamPortalProtocol = 1;
export function readPortalConfig(signal: AbortSignal) {
  return executionJson<{ protocol_version?: number; team_session: boolean; execution_site: string }>(
    { operation: "getTeamPortalConfig" }, { signal },
  );
}

export function readPortalSession(signal: AbortSignal) {
  return executionJson<{
    authenticated: boolean; projects: HubProject[]; enterprise_login: boolean;
  }>({ operation: "getTeamPortalSession" }, { signal });
}

export async function portalSignInHref(destination: string) {
  const sdk = await webBinding();
  return sdk.teamPortalSignInHref(webBase, destination);
}

export function publicPath(path: string) {
  if (!teamPortal) return path;
  const url = new URL(path.replace(/^\//, ""), webBase + "/");
  return url.pathname + url.search + url.hash;
}
