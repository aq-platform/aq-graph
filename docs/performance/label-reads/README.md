# Label-filtered reads and label progress (schema 12)

Measured 2026-12-07 with [`scripts/label-read-benchmark.py`](../../../scripts/label-read-benchmark.py)
against PostgreSQL 15.19 (Debian 12; default `work_mem` 4 MB, `shared_buffers` 128 MB,
2 parallel workers per gather) on an 8-thread Intel i7-6700K development sandbox. These
are SQL-level timings, not service or load measurements: each statement is the exact SQL
text from `src/` (the script extracts it), prepared in psql and run 15 times with
`EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON)`. The median and maximum execution time are
reported. One further `EXPLAIN (ANALYZE, BUFFERS)` run per case gives the retained plan.
`force_custom_plan` matches the unnamed (`persistent(false)`) task-list and progress
statements. The `/nodes` list is a named prepared statement, so it is also measured with
`force_generic_plan`. Raw results and full plans: [before.json](before.json) (migrations
0001–0011) and [after.json](after.json) (0001–0012, the same seeded database after the
index migration and `ANALYZE`).

Reproduce (the script creates and drops only the named database):

```sh
python3 scripts/label-read-benchmark.py --admin-url postgres://USER@127.0.0.1/postgres --schema 11 --out before.json
python3 scripts/label-read-benchmark.py --admin-url postgres://USER@127.0.0.1/postgres --schema 12 --keep --out after.json
```

## Fixture

| Measure | Value |
| --- | ---: |
| Nodes in the table | 106,000 |
| Live tasks in the requested, authorized workspace | 59,382 (618 deleted) |
| Knowledge documents in that workspace | 6,000 |
| Tasks in a second requested workspace without a credential | 40,000 (same label scheme) |
| Distinct labels in the authorized workspace | 2,025 (2,002 with prefix `group:`) |
| `group:alpha` live tasks / documents | 2,376 / 300 |
| `group:beta` live tasks | 59 |
| Tasks without any `group:` label | 11,876 |
| Labels per task | 0–4 |

Each task carries a `group:gNNNN` label in 80% of rows (2,000 values), `group:alpha` in 1 of 25,
`group:beta` in 1 of 1,000, `team:tN` in half and an `sp:N` estimate label in 30%. 40% have a native
`aq:story_points`. States are 20% draft, 20% active, 50% completed and 10% canceled. Rows are inserted
with triggers disabled: the readiness and first-ready triggers maintain derived tables that no label
read uses. The `nodes` heap is 31 MB and the new index 1008 kB.

## Results

Times are median milliseconds over 15 runs.

| Statement | Plan | Before | Before access path | After | After access path |
| --- | --- | ---: | --- | ---: | --- |
| progress, exact `group:alpha` | custom | 110.01 | seq scan | 29.50 | `nodes_labels` bitmap |
| progress, exact `group:beta` | custom | 89.01 | seq scan | 0.98 | `nodes_labels` bitmap |
| progress, prefix `group:`, limit 100 | custom | 388.25 | seq scan | 358.13 | seq scan |
| progress, prefix `group:`, open_only, limit 100 | custom | 328.85 | seq scan | 387.58 | seq scan |
| progress, prefix `group:g001` | custom | 85.44 | seq scan | 79.39 | seq scan |
| task-list `label=group:alpha`, limit 50 | custom | 1.90 | `nodes_task_recency` | 1.12 | `nodes_task_recency` |
| task-list `label=group:beta`, limit 50 | custom | 59.98 | seq scan | 0.57 | `nodes_labels` bitmap |
| `/nodes?label=group:alpha`, limit 50 | custom | 2.50 | `nodes_scope_page` | 2.57 | `nodes_scope_page` |
| `/nodes?label=group:alpha`, limit 50 | generic | 90.91 | parallel seq scan | 42.28 | `nodes_labels` bitmap |
| `/nodes?label=group:beta`, limit 50 | custom | 55.26 | parallel seq scan | 0.95 | `nodes_labels` bitmap |
| `/nodes?label=group:beta`, limit 50 | generic | 64.85 | parallel seq scan | 1.14 | `nodes_labels` bitmap |

## Migration 0012

Before the index, every exact-label statement with a rare label scanned `nodes`. Migration
`0012_label_membership_index.sql` adds `nodes_labels`, a partial GIN index on
`labels jsonb_path_ops WHERE NOT deleted`. All exact-label predicates are
`labels @> jsonb_build_array($label)`. The plans show `Bitmap Index Scan on nodes_labels`
with `Index Cond: (labels @> jsonb_build_array(...))` for both exact progress reads, the
rare-label task list and both `/nodes` plan modes. `jsonb_path_ops` supports only
containment, the one operator these reads use. It is smaller than the default `jsonb_ops`
and does not index keys.

The remaining scans and their reasons:

- **Frequent labels in paged lists** (`group:alpha`: 4% of tasks). The planner keeps the
  ordered `nodes_task_recency` or `nodes_scope_page` walk and filters on containment, which
  stops after about 1,200 rows for a 50-item page. That is cheaper than collecting all
  matches from the index and sorting them.
- **Label prefixes.** No built-in PostgreSQL index operator matches a prefix of an element
  inside a jsonb array. A prefix read must therefore unnest the labels of every live record
  in the requested, authorized workspaces. The scan of `nodes` itself takes about 45 ms
  here; the rest is per-row label unnesting, story-point evaluation and grouping 2,002
  groups. Cost grows linearly with the live records of the requested workspaces and stays
  well inside the 10 s request deadline. Indexing prefixes would need a derived per-label
  table maintained by triggers on every node write. That trades write cost and a new
  invariant for faster reads, and is left as a possible follow-up rather than part of
  this change.
