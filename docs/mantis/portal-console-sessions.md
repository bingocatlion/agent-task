# Self-service console sessions through the team Portal

An authenticated Execution member with a current project mapping and project-wide Hub writer grant can issue a SQLite console instance. The Portal keeps using the existing Execution session and Hub grant. The member does not need an individual enrollment secret or a separate Agent created in advance.

Configure `MANTIS_CONSOLE_PORTAL_KEY_FILE` on both the Portal and the SQLite Hub. Use matching private files with one installation bridge credential of at least 32 printable characters, separate from all Hub task and owner credentials. The Portal uses a team membership configuration and an HTTPS or loopback connection to Hub. Enable this bridge for one Execution account authority and apply SQLite migration 066. The bridge key stays on the servers. The legacy standalone bootstrap and team-adapter console flows keep their existing behavior.

Use the following same-origin POST routes while signed in. The Portal derives the account from the authenticated session and the Hub project from the authorized mapping. Responses use `Cache-Control: no-store`.

| Route under `/api/mantis-portal/console/{project}/` | Request |
| --- | --- |
| `sessions` | `{"request_id":"<unique request ID>"}`, optionally with `"session":"<private grouping value>"` |
| `sessions/list` | `{}` or `{"after":"<next_cursor>"}` |
| `sessions/revoke` | `{"instance_id":"<session.id>"}` |

The first successful issuance response contains `session` metadata and the instance `token`. Transfer the token privately to the local host as `MANTIS_TOKEN`, then launch `mantis-hub stdio -url <hub>`. A retry with the same request ID and parameters, or a session list, returns metadata. If the first response was lost, retry or list to identify the orphaned instance, revoke that instance, and issue a new one with a fresh request ID. Keep session tokens out of tool arguments, logs, and diagnostic transcripts.

An instance has an eight-hour maximum lifetime, capped by the issuing Hub token. Hub checks the original sponsor credential and project grant version in its normal authorization path. Revoking that credential, changing its grant version, or revoking the console instance immediately fences its Hub work. Restoring a changed grant does not reactivate old instances. Existing work leases remain subject to ordinary expiration and recovery. List and revoke remain scoped to the authenticated owner even if several Portal members use one project grant.

The Portal rechecks Execution membership before every issue, list and revoke request. An instance authenticates directly to Hub after issuance. Execution logout or changing a Portal mapping stops Portal operations and does not itself revoke an already delivered Hub credential. Remove or revoke the Hub grant or instance when immediate direct revocation is needed. PostgreSQL, MongoDB, and ScyllaDB self-service migration and runtime parity are pending.
