// SPDX-License-Identifier: GPL-3.0-only
import { useEffect, useState } from "react";

import { embeddedExecution, executionStorageScope } from "./desktop";
import { teamPortal } from "../portal";

import { baseAddress, parseRoute, sectionHref } from "./routes";
import type { Section } from "./routes";

export * from "./routes";

export function routeHref(section: Section, id = "", project = "", node = "") {
  if (!embeddedExecution && !teamPortal) return sectionHref(section, id, project, "", "", "", node);
  const context = parseRoute(location.hash);
  return sectionHref(section, id, project, context.hubProject, "", teamPortal ? context.site : baseAddress(executionStorageScope()), node);
}

export type RunHref = (section: "runs" | "approvals", id: string, project: string, node?: string) => string;

export function useRoute() {
  const [route, update] = useState(() => parseRoute(location.hash));
  useEffect(() => {
    const changed = () => update(parseRoute(location.hash));
    window.addEventListener("hashchange", changed);
    return () => window.removeEventListener("hashchange", changed);
  }, []);
  return route;
}
