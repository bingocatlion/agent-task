# Verify the execution workbench approval loop

## Why
Separate Runner and Hub tests do not establish which instance executed a task approved in the browser.

## What Changes
Expose Hub dispatch from the execution runs page and exercise a role-bound Codex, a human workflow gate and the original Hub task review through the production pages.
