// SPDX-License-Identifier: GPL-3.0-only
import { useCallback } from "react";
import type { HubApi, HubProjectDispatch } from "@mantis/sdk";
import type { RunHref } from "./navigation";
import { useQuery } from "./query";
import { baseAddress, muiRunHref, workbenchHref } from "./routes";
import type { Route } from "./routes";

type DispatchLink = Awaited<ReturnType<HubApi["dispatchLink"]>>;

function matchesRun(link: DispatchLink, site: string, project: string, id: string) {
  return link.run_id === id && link.platform_project === project && Boolean(link.run_url &&
    baseAddress(link.run_url) === site && muiRunHref(link.run_url, id, project));
}

export function useExecutionScope(
  api: HubApi, route: Route, project: string, site: string,
  mappings: Awaited<ReturnType<HubApi["executionProjects"]>> | undefined, runs: HubProjectDispatch[],
) {
  const projects = [...new Set((mappings ?? [])
    .filter(binding => baseAddress(binding.base_url) === site)
    .map(binding => binding.platform_project))];
  const rightSite = !route.site || route.site === site;
  const matchedProject = route.hubProject === project;
  const runRoute = Boolean(site && rightSite && matchedProject && route.id &&
    (route.section === "runs" || route.section === "approvals"));
  const request = runRoute && route.site && route.receipt ? route.receipt : "";
  const receipt = useQuery(useCallback((signal: AbortSignal) => request
    ? api.dispatchLink(project, request, { signal }) : Promise.resolve(undefined), [api, project, request]), request ? 5000 : 0);
  const matching = (link: DispatchLink) => matchesRun(link, site, route.project, route.id);
  const linkedRun = runRoute && (route.receipt
    ? receipt.value?.request_id === request && matching(receipt.value) ? receipt.value : undefined
    : runs.find(matching)) || undefined;
  const verifiedRoute = route.receipt ? Boolean(linkedRun) : projects.includes(route.project) && Boolean(route.site || !route.id);
  const runHref: RunHref = (section, id, executionProject, node) => {
    const dispatch = runs.find(link => matchesRun(link, site, executionProject, id));
    return workbenchHref(project, executionProject, section, id, dispatch?.request_id, site, node);
  };
  return {
    projects, linkedRun, rightSite, runHref, receiptLoading: Boolean(request && receipt.loading),
    selected: rightSite && matchedProject && verifiedRoute ? route.project : "",
  };
}
