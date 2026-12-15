// SPDX-License-Identifier: GPL-3.0-only
import { invoke } from "@tauri-apps/api/core";
import { readBoundJson } from "@mantis/sdk";
import type { CallOptions, HubApi, HubBatchReviewInput, HubDispatchAction, HubProject, HubReview } from "@mantis/sdk";
import { embeddedExecution } from "./execution/desktop";
import { webBinding } from "./execution/sdk";

type WorkbenchCall =
  | { operation: "whoami" | "listProjects" | "boardBootstrap" }
  | { operation: "createProject"; input: HubProject & { request_id?: string } }
  | { operation: "task"; project: string; taskId: string }
  | { operation: "taskDispatch"; project: string; taskId: string }
  | { operation: "executionProjects" | "projectDispatches"; project: string }
  | { operation: "dispatchLink" | "resumeDispatch"; project: string; requestId: string }
  | { operation: "submitDispatch"; input: {
      project: string; task_id: string; request_id: string; binding_id: string; binding_version: number;
      base_url: string; platform_project: string; workflow_id: string;
    } }
  | { operation: "controlDispatch"; input: {
      project: string; request_id: string; action: HubDispatchAction; control_request_id?: string | undefined;
    } }
  | ({ operation: "review" } & HubReview)
  | ({ operation: "reviewBatch" } & HubBatchReviewInput);

type WorkbenchApi = Pick<HubApi, "whoami" | "projects" | "boardBootstrap" | "createProject" | "task" |
  "taskDispatch" | "dispatchTask" | "resumeDispatch" | "controlDispatch" |
  "projectDispatches" | "dispatchLink" | "executionProjects" | "review" | "reviewBatch">;

type Connection =
  | { base: string; scope?: string; bearer?: string }
  | { dispatcher?: { project: string; agent: string } };

export function hubWorkbench(connection: Connection): WorkbenchApi {
  function json<T>(call: WorkbenchCall, options?: CallOptions) {
    return readBoundJson<T>(async signal => {
      if (!("base" in connection) && embeddedExecution) {
        const reply = await invoke<{ status: number; body: string; request_id?: string }>("hub_workbench_request", {
          call, dispatcher: connection.dispatcher ?? null,
        });
        signal.throwIfAborted();
        const headers = new Headers({ "Content-Type": "application/json" });
        if (reply.request_id) headers.set("X-Request-ID", reply.request_id);
        const body = [204, 205, 304].includes(reply.status) ? null : reply.body;
        return new Response(body, { status: reply.status, headers });
      }
      if (!("base" in connection)) throw new Error("Hub workbench requires a connection");
      const sdk = await webBinding();
      signal.throwIfAborted();
      return sdk.fetchHubWorkbenchOperation(connection.base, JSON.stringify(call), connection.scope, connection.bearer, signal);
    }, options);
  }

  return {
    whoami: options => json({ operation: "whoami" }, options),
    projects: options => json({ operation: "listProjects" }, options),
    boardBootstrap: options => json({ operation: "boardBootstrap" }, options),
    createProject: (input, requestId) => json({ operation: "createProject", input: { ...input, request_id: requestId } }),
    task: (project, taskId, options) => json({ operation: "task", project, taskId }, options),
    taskDispatch: (project, taskId, options) => json({ operation: "taskDispatch", project, taskId }, options),
    executionProjects: (project, options) => json({ operation: "executionProjects", project }, options),
    projectDispatches: (project, options) => json({ operation: "projectDispatches", project }, options),
    dispatchLink: (project, requestId, options) => json({ operation: "dispatchLink", project, requestId }, options),
    dispatchTask: (project, task, requestId, target) => json({ operation: "submitDispatch", input: {
      project, task_id: task, request_id: requestId, binding_id: target.id, binding_version: target.version,
      base_url: target.base_url, platform_project: target.platform_project, workflow_id: target.workflow_id,
    } }),
    resumeDispatch: (project, requestId, options) => json({ operation: "resumeDispatch", project, requestId }, options),
    controlDispatch: (project, request, action, id) => json({ operation: "controlDispatch", input: {
      project, request_id: request, action, control_request_id: id,
    } }),
    review: input => json({ operation: "review", ...input }),
    reviewBatch: input => json({ operation: "reviewBatch", ...input }),
  };
}
