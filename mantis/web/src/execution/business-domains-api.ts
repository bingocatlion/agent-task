// SPDX-License-Identifier: GPL-3.0-only
import type { components, operations, Project } from "@mantis/sdk";
import { executionJson } from "./sdk";

type Domain = components["schemas"]["BusinessDomain"];
export type BusinessDomainInput = Pick<Domain, "id" | "name" | "active" | "description"> & {
  managerIds: number[] | null;
  viewerIds: number[] | null;
};
export type BusinessDomain = BusinessDomainInput & Required<Pick<Domain, "createdAt" | "updatedAt" | "description">>;
export type BusinessDomainDirectory = {
  items: { domain: BusinessDomain; canManage: boolean; canView: boolean }[];
  canAdmin: boolean;
  userId: number;
};
export type BusinessDomainAssignmentInput = operations["assignProjectBusinessDomain"]["requestBody"]["content"]["application/json"];
export type BusinessDomainAssignment = Required<components["schemas"]["BusinessDomainAssignment"]>;

export type BusinessDomainCall =
  | { action: "listBusinessDomains" }
  | { action: "saveBusinessDomain"; input: BusinessDomainInput; createOnly?: boolean }
  | { action: "assignProjectBusinessDomain"; projectId: string; input: BusinessDomainAssignmentInput }
  | { action: "getProjectBusinessDomainHistory"; projectId: string };

export const businessDomains = {
  list: (signal?: AbortSignal) =>
    executionJson<BusinessDomainDirectory>({ operation: "projectCatalog", call: { action: "listBusinessDomains" } }, { signal }),
  save: (input: BusinessDomainInput, createOnly?: boolean, signal?: AbortSignal) =>
    executionJson<BusinessDomain>({ operation: "projectCatalog", call: { action: "saveBusinessDomain", input, createOnly } }, { signal }),
  assign: (projectId: string, input: BusinessDomainAssignmentInput, signal?: AbortSignal) =>
    executionJson<Project>({ operation: "projectCatalog", call: { action: "assignProjectBusinessDomain", projectId, input } }, { signal }),
  history: (projectId: string, signal?: AbortSignal) =>
    executionJson<BusinessDomainAssignment[]>({ operation: "projectCatalog", call: { action: "getProjectBusinessDomainHistory", projectId } }, { signal }),
};
