// SPDX-License-Identifier: GPL-3.0-only
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { runInNewContext } = require("node:vm");

const script = readFileSync("execution-entry.js", "utf8");
function destination(bookmark, batches, savedProject = null) {
  let target = null;
  runInNewContext(script, {
    URL,
    URLSearchParams,
    document: { currentScript: { dataset: { rollout: batches } } },
    location: {
      href: "https://mantis.example" + bookmark,
      replace(value) { target = value; },
    },
    localStorage: { getItem: () => savedProject },
  });
  return target;
}

assert.equal(destination("/", "core"), "/execution/#/projects");
assert.equal(destination("/index.html?projectId=testing#/runs/run-42", "core"), "/execution/#/runs/run-42?project=testing");
assert.equal(destination("/?issueId=issue%201&projectId=testing#/issues", "core"), "/execution/#/issues/issue%201?project=testing");
assert.equal(destination("/?code=example-code#/runs/run-42", "core"), "/execution/?code=example-code#/runs/run-42");
assert.equal(destination("/#/projects/testing", "core", "another"), "/execution/#/projects/testing?project=testing");
assert.equal(destination("/#/runs", "core", "testing"), "/execution/#/runs?project=testing");
assert.equal(destination("/?mantisLegacy=1&projectId=testing#/runs/run-42", "core"), null);
assert.equal(destination("/#/runs/run-42", "workbench"), "/?mantisLegacy=1#/runs/run-42");
assert.equal(destination("/#/projects/testing/repos", "core"), "/?mantisLegacy=1#/projects/testing/repos");
assert.equal(destination("/#/projects/new", "core"), "/?mantisLegacy=1#/projects/new");
assert.equal(destination("/#/approvals", "core"), "/?mantisLegacy=1#/approvals");
assert.equal(destination("/#/runs/%2fescape", "core"), "/?mantisLegacy=1#/runs/%2fescape");
assert.equal(destination("/#/runs//run-42", "core"), "/?mantisLegacy=1#/runs//run-42");
assert.equal(destination("/?tab=history#/runs/run-42", "core"), "/?tab=history&mantisLegacy=1#/runs/run-42");
assert.equal(destination("/#/flow/loop-42?project=testing", "core,workbench"), "/execution/#/workflows/loop-42?project=testing");
assert.equal(destination("/#/playbooks?project=testing", "workbench"), "/execution/#/workflows?project=testing");
assert.equal(destination("/#/collaboration/session-42", "workbench"), "/?mantisLegacy=1#/collaboration/session-42");
assert.equal(destination("/#/runners", "admin"), "/execution/#/admin/runners");
assert.equal(destination("/#/dockerfiles", "admin"), "/execution/#/admin/sandboxes");
assert.equal(destination("/#/settings/executors/quick-access", "admin"), "/?mantisLegacy=1#/settings/executors/quick-access");
assert.equal(destination("/#/skills/agent-skill", "admin"), "/?mantisLegacy=1#/skills/agent-skill");
assert.equal(destination("/bot-bind.html#request=token", "core,admin"), null);
assert.equal(destination("/#/runs/run-42", ""), null);
