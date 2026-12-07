# Operating aq-graph

This runbook applies to the standalone Compose stack and one authoritative PostgreSQL database. It never requires an Agent Q installation or access to AQ data. Local setup binds HTTP to loopback; PostgreSQL remains on an internal network without a host port. Remote clients need an authenticated HTTPS/private-network route, configured separately from the graph domain.

## Configuration and readiness

`DATABASE_URL` is required by `serve`. The default bind is `127.0.0.1:8741`; the Compose container binds internally to `0.0.0.0:8741`, with a loopback-only host mapping. `AQ_GRAPH_POOL_SIZE` defaults to 20 and is limited to 1–128. Startup retries connection establishment ten times, applies embedded migrations, and fails before serving if migration or bootstrap fails. PostgreSQL driver errors, credentials, connection URLs and request bodies are deliberately excluded from application error output.

Service pool connections disable PostgreSQL JIT for these bounded OLTP queries. The measured generic readiness plan otherwise spent about 28 ms compiling 89 functions per execution. This is a per-connection setting; it does not change cluster defaults or claim that JIT is unsuitable for unrelated analytical workloads.

`GET /health/live` checks process reachability. `GET /health/ready` checks database/schema readiness. Neither requires credentials. Compose waits for PostgreSQL health before starting the service and probes service readiness. A successful readiness response does not prove spare capacity. Monitor error rates, overload responses, lock waits, pool waits and resource use during traffic.

The service admits at most 256 application requests and holds admission through response buffering and serialization; it releases admission before socket-write completion. Axum does not cap accepted connection count. A production ingress must bound connections, header/body read time, response write time and slow clients. The service bounds request/response bodies and application request duration. Clients must use server caps described in [docs/api.md](api.md), consume pagination and respect context truncation. HTTP 503/429 includes retry guidance; use jittered backoff and preserve mutation idempotency keys. A timeout may occur after a transaction committed, so a fresh key is unsafe for retry.

## Credentials

`init` writes a mode-0600 JSON config containing an endpoint, workspace UUID and credential file path. It does not configure or clone a server. Client overrides are `AQ_GRAPH_CONFIG`, `AQ_GRAPH_ENDPOINT`, `AQ_GRAPH_WORKSPACE`, `AQ_GRAPH_TOKEN_FILE`, or `AQ_GRAPH_TOKEN`. A configured file takes precedence over the token environment variable. `--token-file` is the only credential-related CLI argument; never pass token values through arguments.

Initial service bootstrap accepts `AQ_GRAPH_BOOTSTRAP_WORKSPACE`, `AQ_GRAPH_BOOTSTRAP_ACTOR`, and `AQ_GRAPH_BOOTSTRAP_TOKEN_FILE` or `AQ_GRAPH_BOOTSTRAP_TOKEN`. Only token hashes persist. Bootstrap may initialize a new workspace or verify the matching existing admin credential; it cannot replace workspace credentials. Removing the original credential while retaining stale bootstrap configuration will prevent restart.

After the first successful bootstrap, remove all bootstrap environment settings from the service configuration before credential rotation. For Compose, edit the service environment block to remove `AQ_GRAPH_BOOTSTRAP_WORKSPACE`, `AQ_GRAPH_BOOTSTRAP_ACTOR`, `AQ_GRAPH_BOOTSTRAP_TOKEN_FILE`, and remove the bootstrap-token service mount. Keep your administrative client token in its private file. Restart and verify authenticated reads before rotating. Store recovery credentials securely off-host.

Admins can grant/rotate scoped identities with `POST /v1/workspaces/WORKSPACE/credentials` and revoke them with `DELETE /v1/workspaces/WORKSPACE/credentials/ACTOR`. Use the versioned API with credentials sourced securely in memory, not shell arguments or checked-in JSON. Read, write and admin are separate capabilities, scoped to a workspace. Ordinary graph writers cannot erase history or omit required historical writes. Keep an independently tested admin credential available when rotating; do not revoke your only administrative route.

The local initializer creates `.local` mode 0700, client token mode 0600, and PostgreSQL password mode 0644 under that private directory. The service runs with the local user's uid/gid; only the selected secret files are bind-mounted. PostgreSQL's separate unprivileged uid needs the password-file read permission. Protect the parent directory and backups. The production image itself defaults to uid/gid 10001 and does not need a writable filesystem.

## Backup

Backups contain durable graph content, history and credential hashes. Treat them as sensitive data. Durable node history is kept. Idempotency receipts are a rolling set that the service deletes itself after 7 days ([spec 0001](specs/0001-aq-graph.md); 2026-11-13, pending: nothing deletes them yet). Do not prune receipt or history tables by hand; pruning node history needs a separately documented pinned-revision policy. Diagnostics have bounded Docker log retention (three files, ten megabytes each).

```sh
scripts/backup.sh /secure/backups/aq-graph-2026-10-29.dump
```

The helper runs online `pg_dump` in custom format, with no owner/ACL statements, under `umask 077`; it writes a temporary file, checks nonempty output, then publishes a SHA-256 checksum. It refuses to overwrite an existing destination. PostgreSQL provides a consistent snapshot while the service remains live. The database must retain production-equivalent durability settings. The helper backs up the application database only, not cluster roles, external artifacts, secrets or TLS configuration. Archive those separately with the deployment manifest and binary/image version.

Copy both dump and checksum to encrypted off-host storage. Set a backup interval and retention policy that match your recovery point objective. A checksum proves transport integrity, not database recoverability. Schedule restoration drills and retain their evidence.

## Restore and verification

Restore first into a new isolated database; the helper refuses an authoritative destination name:

```sh
scripts/restore.sh /secure/backups/aq-graph-2026-10-29.dump aq_graph_restore_drill_20261029
```

It verifies the checksum, creates a fresh database, restores with a single transaction and error-stop, then analyzes tables. Existing destination databases cause a safe failure. A failed restore may leave an empty destination; inspect and drop only that isolated destination before retrying.

Before cutover:

1. Record source counts for nodes, edges, revisions, history, revision relationship snapshots, change sets and receipts at backup time, using a consistent read-only database snapshot. Compare restored counts and representative immutable revision hashes. New source writes after backup naturally change current source counts.
2. Start the **same image version** on an isolated loopback port against the restored database, with bootstrap disabled. Verify readiness and authentication. Keep it unreachable from production consumers.
3. Exercise representative get/context, ready, search, paginated history, exact revision reads including relationship availability, node/relationship diffs, pinned revisions, draft inspection and idempotent replay using read-only requests wherever possible. Execute write checks only on the isolated clone. Check both authorized access and rejected workspace/credential access.
4. Restart the isolated service and recheck committed data and idempotency. Document backup timestamp, counts, hashes, binary/schema versions, verification commands, results and recovery time.
5. For actual recovery, stop original writers and isolate the old service, explicitly select the restored database, start the compatible service, verify again, then route clients to it. Retain the old database until reconciliation and recovery approval are complete.

The scripts never change the live service connection string or route clients. Restoring a prior backup loses later writes unless a separately configured WAL/PITR recovery process covers them. Off-host backups and WAL archiving are operator responsibilities. PostgreSQL major upgrades require a separate tested procedure.

## Upgrade, rollback and shutdown

Pin released images by OCI digest; use the version tag only for discovery. Each GitHub release attaches `image-reference.txt` and `release-provenance.json`, binding the pushed digest to its source revision, Rust 1.96.1 toolchain, Cargo.lock SHA-256, target and pinned Docker bases. The workflow also emits BuildKit provenance. Back up and verify recovery before migrating. Record the current schema version from `_sqlx_migrations`, release identifier and relevant configuration. Run the proposed image against an isolated restored copy and verify compatibility, migration timing and representative reads/writes before live rollout.

The current API version is 1 and the current schema is **12** (migration `0012`). Use an image compatible with the database schema. Schema upgrades have no supported down migrations. Rebuilding the readiness projection repairs derived rows within the current schema.

Rollback means stopping graph writers, restoring a verified pre-upgrade backup into an isolated database, starting the image compatible with that backup, validating it, and reconciling later writes before routing clients to it. Retain the upgraded database for reconciliation; writes after the backup are absent from the restore unless explicitly recovered. Replacing the image alone cannot roll back the schema. Future releases must explicitly state compatible schema ranges and irreversible changes.

Migrations `0004` and `0005` tighten the standalone baseline to selected v1 contracts. They refuse incompatible existing endpoint kinds, multiple structural parents, excessive depth, combined dependency cycles, or verified/retired knowledge without the new attribution/reason fields. They never delete invalid edges or invent verification evidence. Restore a backup into an isolated database, inspect the migration diagnostics, and reconcile the affected records explicitly before retrying. Historical snapshots stay unchanged; current authors are recovered from the original revision. Older arbitrary provenance may remain readable but must be reconciled to typed descriptors before editing or restoring that content. Migration preflight is not a v1 data importer.

`docker compose stop graph` sends termination and allows 40 seconds for request draining. The HTTP server handles SIGINT/SIGTERM gracefully. Keep clients' original idempotency keys for interrupted/uncertain requests, restart, check readiness, and retry identical operations. Never delete the PostgreSQL volume during restart or upgrade. `docker compose down` preserves it; `down --volumes` is destructive and is reserved for disposable test stacks.


Migration `0006` establishes the shared logical revision engine. A revision captures task or knowledge state and the record’s relationship membership: outgoing edges plus incoming `blocks`/`parent-child` edges. Structural changes version both endpoints; informational changes version their source. Current `version` remains the optimistic concurrency token, and the existing `content_revision` field becomes the logical revision identifier. Content, lifecycle, membership, parent and tombstone changes are versioned together; no-op writes do not create revisions.

The upgrade preserves all legacy historical snapshots and appends an explicitly attributed current-state baseline with current relationships. It does not reconstruct historical link sets. Exact reads of old incomplete snapshots return `relationships_available:false` and `links:null`; restoration rejects them. Back up and inspect the baseline/change-set attribution and both current/history counts on a restored clone before live upgrade. An old image must never run against schema 0006.

Restore uses the same option for tasks and knowledge: by default it restores content/relationships and preserves current task state, retirement state/reason, successor pointer and deletion tombstone. `--include-lifecycle` additionally restores historical lifecycle/tombstone state and requires an administrator for either kind. Both paths recheck current authority, expected versions, target access and graph invariants; a meaningful restore clears current verification for either kind, a true no-op preserves it, and neither mode revives an old badge or grants authority. A single restore is bounded to 100 relationship changes. A restore is a new attributed revision, and an uncertain response must be retried with the identical idempotency key. In restore drills, verify both modes on isolated data and compare exact relationship snapshots and diffs, not only node bodies.

Migration `0007` makes classification, verification and typed nullable summary/date/successor fields common to both kinds. Canonical API output uses `content_type`; the old `knowledge_type` input remains an alias for receipt compatibility. Current tasks without classification/verification receive `note`/`unverified` and an attributed baseline reusing their exact relationship set. Historical stored payloads are preserved. A current task lacking an exact link snapshot causes preflight refusal; reconcile internal aq-graph data explicitly on an isolated restore, never fabricate old membership. This is a normal aq-graph schema upgrade, not a v1 importer.

Migration `0008` builds an internal readiness projection containing each node's live child count and active-task eligibility. It locks nodes and edges while backfilling and installing triggers; schedule the upgrade with graph writers stopped and test its duration on a restored copy. It changes neither public node fields nor existing revisions/history. Triggers maintain the projection in the same transaction as lifecycle and relationship changes, including restoration. Body-only edits do not update it. Ancestor and prerequisite checks still read current graph state.

Migration `0011` runs automatically when the new aq-graph image starts against its graph database. Follow the upgrade procedure above and stop graph writers before startup. The migration locks nodes and edges, finds live parent-child edges by the stored workspace and child UUIDs, and retires those whose child is completed, canceled, or deleted. It records the removed edge versions and history under `system:migration`. The existing triggers update readiness in that transaction. Running the SQL again against the same state makes no further changes.

For aq-worker, verify parent `45b196e7` after rollout. A read-only lookup on the target aq-graph database resolves its full UUID and edge identities from the reported prefixes.

```sql
SELECT e.workspace_id, e.source AS parent_id, e.target AS child_id,
       e.id AS edge_id, e.deleted, child.task_state
FROM edges e
JOIN nodes child ON child.workspace_id=e.workspace_id AND child.id=e.target
WHERE e.edge_type='parent-child' AND e.source::text LIKE '45b196e7%'
  AND ((e.id::text LIKE '04698699%' AND e.target::text LIKE '6ce8e1fe%')
    OR (e.id::text LIKE '431dd39c%' AND e.target::text LIKE '45f871c5%'));
```

Expect two deleted edges with completed children. Confirm migration `0011` has a successful row in `_sqlx_migrations` and check the resolved parent's readiness. Parent `733b6eff` was repaired manually on 2026-12-07 and is retained as a regression fixture only.

Migration `0012` adds `nodes_labels`, a partial GIN index (`jsonb_path_ops`) over live node labels. It serves exact-label task lists, record lists and label progress. It changes no data. `CREATE INDEX` blocks node writes while it builds, so schedule it like the other upgrades; on the 106,000-node benchmark fixture the index is about 1 MB ([evidence](performance/label-reads/README.md)).

To inspect the derived state, run `psql -v ON_ERROR_STOP=1 -f scripts/check-ready-projection.sql` with the intended database selected through your normal PostgreSQL environment. Zero result rows means no discrepancies. If repair is needed, `scripts/rebuild-ready-projection.sql` atomically recomputes counts and eligibility under table locks without revising nodes or history; it blocks graph writers and fails if it cannot acquire the locks within five seconds. Run the check again afterward. These are administrator operations, not service request paths. Ordinary upgrades and writes require no manual rebuild.

Protect summaries as derived assertions: clients submit text or explicit null with both expected CAS version and the current source revision. A saved summary creates a new revision pinned to the prior source. Meaningful content, metadata, source, verification, retirement or relationship changes invalidate it. Inspect summary/source pairs and historical revisions during restore drills. Dates are UTC microsecond metadata, not scheduling controls: validity filters are half-open and review filters require a nonempty due marker. Task deadlines and reminder delivery remain caller-owned.

Retirement and verification require administrator authority for both kinds. Lists/search hide retired nodes by default; search defaults to both kinds and hides disputed nodes unless requested, while plain lists retain disputed nodes. Intrinsic readiness excludes retired tasks and descendants of retired parents; retirement never resolves an unfinished prerequisite. Supersession can connect either kind, points successor→old, and may form acyclic forwarding chains. Correct successor pointers and required edges together in an atomic batch before removing an edge/deleting a named successor. Retired content is immutable except privileged retirement reason/pointer corrections; unretirement uses explicit administrator lifecycle restore.

## Diagnostics

Inspect `docker compose ps` and bounded `docker compose logs --tail 100 graph`. Avoid debug logging of HTTP headers, request bodies, environment variables or connection strings. For PostgreSQL, inspect `pg_stat_activity`, `pg_stat_database`, `pg_locks`, and query plans using trusted administrative access. Investigate long transactions, pool exhaustion and serialization conflicts before increasing capacity. No unbounded request/transaction retry loops are permitted.

The load harness in [benchmark.md](benchmark.md) reports client-visible failures and latency, including overload and expected semantic rejects. Host CPU/memory, database lock/I/O behavior and service-observed request timing need separate collection. A green readiness endpoint or a successful-request p95 alone does not establish production capacity.

## Reproducible disposable deployment drill

Run `python3 scripts/deployment-smoke.py` on Linux with Python 3 and Docker Compose available. CI invokes this same command. It builds the production Dockerfile and exercises an isolated PostgreSQL 17 stack on loopback port 18746 under project `aq-graph-validation`, using a temporary copy of the Compose manifest and freshly generated secrets. It refuses existing resources for that project and uses a local lock to prevent concurrent drills. It never reads or changes the repository's `.local` credentials or default Compose project. Cleanup removes the disposable stack, volumes and temporary secrets on normal exit and Python exceptions. Forced process termination can require manual cleanup of that project.

The graph joins a frontend network so its loopback HTTP publication is reachable, and a separate internal database network. PostgreSQL joins only the database network and has no published port. Internal-only networking for the graph can make the container readiness probe succeed while host HTTP connections fail; the drill verifies both container readiness and authenticated host HTTP operations.

The drill checks initializer rerun preservation, the exact configured image, nonroot identity, a read-only root filesystem, fresh migration/bootstrap, restart, same-schema container recreation, exact current/history/revision/relationship/diff/draft/summary responses, and identical idempotent receipts. An online backup is restored into an isolated database, all public table row counts and deterministic row-content digests are compared, and the same image is started against that clone with bootstrap disabled. The clone must preserve the API snapshots and receipts, accept a new write, and preserve/replay that write across restart. Negative checks cover checksum mismatch, invalid archives, existing destination refusal, authoritative destination-name refusal and existing backup refusal.

To reuse an already built image, set `AQ_GRAPH_SMOKE_SKIP_BUILD=1` and optionally `AQ_GRAPH_SMOKE_IMAGE=aq-graph:validation`. This validates that image's deployment behavior; it does not rebuild current source. `AQ_GRAPH_SMOKE_PROJECT` must start with `aq-graph-validation`; `AQ_GRAPH_SMOKE_PORT` must be a nondefault available port. Override them when running independent drills. The initializer uses `AQ_GRAPH_PORT` only when creating a new CLI configuration; rerunning it preserves an existing configuration and credentials.

This is a same-schema recreation and recovery drill. It does not prove a PostgreSQL major upgrade, cross-schema migration, old-image rollback, off-host backup transport, TLS/ingress configuration, or production recovery time objectives. See [deployment validation evidence](deployment-validation.md) for the recorded run.
