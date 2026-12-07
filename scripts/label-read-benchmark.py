#!/usr/bin/env python3
"""Measure label-filtered reads and label progress SQL on a synthetic fixture.

Creates a disposable database, applies migrations up to --schema, seeds the
fixture described in docs/performance/label-reads/README.md directly in SQL and runs
the exact statements from src/ through psql with EXPLAIN. --admin-url names a
maintenance database used only to drop and recreate --database, which must be
a disposable benchmark database.

    python3 scripts/label-read-benchmark.py --admin-url postgres://USER@127.0.0.1/postgres \
        --database aq_graph_label_bench --schema 11 --out /tmp/before.json
"""
import argparse
import hashlib
import json
import pathlib
import re
import statistics
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
VISIBLE = "00000000-0000-4000-8000-00000000a001"
OTHER = "00000000-0000-4000-8000-00000000a002"
TOKEN_HASH = hashlib.sha256(b"label-read-benchmark").hexdigest()


def rust_strings(text):
    """Decode the plain and raw string literals of a Rust source fragment."""
    found = []
    for raw, plain in re.findall(r'r#"(.*?)"#|"((?:[^"\\]|\\.)*)"', text, re.S):
        found.append(raw if raw else re.sub(r"\\(.)", lambda m: {"n": "\n"}.get(m.group(1), m.group(1)), plain))
    return found


def statements():
    progress = (ROOT / "src/store/label_progress.rs").read_text()
    exact = rust_strings(progress.split("const EXACT_MATCH")[1].split(";")[0])
    prefix = rust_strings(progress.split("const PREFIX_MATCH")[1].split(");")[0])
    template = rust_strings(progress.split("const PROGRESS_SQL: &str = ")[1].split('"#;')[0] + '"#')[0]
    work_list = (ROOT / "src/store/work_list.rs").read_text()
    task_list = rust_strings(work_list.split("query_scalar::<_, Value>(")[1])[0]
    queries = (ROOT / "src/store/queries.rs").read_text()
    list_parts = rust_strings(queries.split("let sql = format!(")[1].split(");")[0])
    nodes_list = list_parts[0].replace("{}", list_parts[1])
    return {
        "progress_exact": template.replace("{group}", exact[1]).replace("{filter}", exact[0]),
        "progress_prefix": template.replace("{group}", prefix[1]).replace("{filter}", prefix[0]),
        "task_list": task_list,
        "nodes_list": nodes_list,
    }


def psql(url, sql, check=True, single=False):
    result = subprocess.run(
        ["psql", url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-At"] + (["--single-transaction"] if single else []),
        input=sql, text=True, capture_output=True,
    )
    if check and result.returncode:
        sys.exit(result.stderr)
    return result.stdout


# Rows are inserted with triggers disabled: the readiness projection and
# first-ready triggers maintain derived tables that no label read touches, and
# their per-row work would dominate seeding time.
SEED = f"""
SET session_replication_role = replica;
INSERT INTO workspaces(id) VALUES ('{VISIBLE}'), ('{OTHER}');
INSERT INTO credentials(workspace_id, actor_id, token_hash, capability)
VALUES ('{VISIBLE}', 'bench', '{TOKEN_HASH}', 'read');
-- Tasks: 60,000 visible, 40,000 in another workspace with the same labels.
INSERT INTO nodes(id, workspace_id, kind, version, content_revision, title, body, acceptance_criteria,
                  labels, metadata, task_state, created_at, updated_at)
SELECT md5('task' || w || ':' || i)::uuid, w, 'task', 1, 1, 'Task ' || i, 'Synthetic body ' || i, '',
       to_jsonb(array_remove(ARRAY[
           CASE WHEN i % 10 < 8 THEN 'group:g' || lpad(((i * 7919) % 2000)::text, 4, '0') END,
           CASE WHEN i % 25 = 0 THEN 'group:alpha' END,
           CASE WHEN i % 1000 = 7 THEN 'group:beta' END,
           CASE WHEN i % 2 = 0 THEN 'team:t' || (i % 20) END,
           CASE WHEN i % 10 < 3 THEN 'sp:' || (1 + i % 13) END
       ], NULL)),
       CASE WHEN i % 5 < 2 THEN jsonb_build_object('aq:story_points', 1 + i % 8) ELSE '{{}}' END,
       (ARRAY['draft','draft','active','active','completed','completed','completed','completed','completed','canceled'])[1 + i % 10],
       '2026-01-01'::timestamptz + i * interval '1 minute', '2026-01-01'::timestamptz + i * interval '1 minute'
FROM (VALUES ('{VISIBLE}'::uuid, 60000), ('{OTHER}'::uuid, 40000)) s(w, n), generate_series(1, n) i;
-- Knowledge: 6,000 visible documents, one in twenty labelled group:alpha.
INSERT INTO nodes(id, workspace_id, kind, version, content_revision, title, body, acceptance_criteria,
                  labels, created_at, updated_at)
SELECT md5('doc' || i)::uuid, '{VISIBLE}', 'knowledge', 1, 1, 'Document ' || i, 'Synthetic', '',
       to_jsonb(array_remove(ARRAY['group:g' || lpad(((i * 104729) % 2000)::text, 4, '0'),
                                   CASE WHEN i % 20 = 0 THEN 'group:alpha' END], NULL)),
       now(), now()
FROM generate_series(1, 6000) i;
UPDATE nodes SET deleted = true WHERE workspace_id = '{VISIBLE}' AND title LIKE 'Task %' AND split_part(title, ' ', 2)::int % 97 = 0;
SET session_replication_role = origin;
VACUUM ANALYZE;
"""

DISTRIBUTION = f"""
SELECT json_build_object(
  'nodes', (SELECT count(*) FROM nodes),
  'visible_live_tasks', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND kind='task' AND NOT deleted),
  'visible_deleted_tasks', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND deleted),
  'visible_documents', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND kind='knowledge'),
  'other_workspace_tasks', (SELECT count(*) FROM nodes WHERE workspace_id='{OTHER}'),
  'distinct_visible_labels', (SELECT count(DISTINCT l) FROM nodes, jsonb_array_elements_text(labels) l WHERE workspace_id='{VISIBLE}' AND NOT deleted),
  'distinct_group_labels', (SELECT count(DISTINCT l) FROM nodes, jsonb_array_elements_text(labels) l WHERE workspace_id='{VISIBLE}' AND NOT deleted AND l LIKE 'group:%'),
  'group_alpha_live_tasks', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND NOT deleted AND kind='task' AND labels @> '["group:alpha"]'),
  'group_alpha_documents', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND NOT deleted AND kind='knowledge' AND labels @> '["group:alpha"]'),
  'group_beta_live_tasks', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND NOT deleted AND kind='task' AND labels @> '["group:beta"]'),
  'tasks_without_group_label', (SELECT count(*) FROM nodes WHERE workspace_id='{VISIBLE}' AND NOT deleted AND kind='task' AND NOT labels::text LIKE '%group:%'),
  'labels_per_task_max', (SELECT max(jsonb_array_length(labels)) FROM nodes WHERE kind='task'),
  'nodes_size', pg_size_pretty(pg_relation_size('nodes')),
  'label_index_size', (SELECT pg_size_pretty(pg_relation_size(c.oid)) FROM pg_class c WHERE relname='nodes_labels')
)
"""

WORKSPACES = f"ARRAY['{VISIBLE}','{OTHER}']::uuid[]"
CASES = [
    ("progress exact group:alpha", "progress_exact", f"{WORKSPACES}, '{TOKEN_HASH}', 'group:alpha', false, 101, 20"),
    ("progress exact group:beta", "progress_exact", f"{WORKSPACES}, '{TOKEN_HASH}', 'group:beta', false, 101, 20"),
    ("progress prefix group: limit 100", "progress_prefix", f"{WORKSPACES}, '{TOKEN_HASH}', 'group:', false, 101, 20"),
    ("progress prefix group: open_only limit 100", "progress_prefix", f"{WORKSPACES}, '{TOKEN_HASH}', 'group:', true, 101, 20"),
    ("progress prefix group:g001", "progress_prefix", f"{WORKSPACES}, '{TOKEN_HASH}', 'group:g001', false, 101, 20"),
    ("task-list label group:alpha limit 50", "task_list",
     f"{WORKSPACES}, '{TOKEN_HASH}', NULL, NULL, NULL, NULL, 51, 'group:alpha'"),
    ("task-list label group:beta limit 50", "task_list",
     f"{WORKSPACES}, '{TOKEN_HASH}', NULL, NULL, NULL, NULL, 51, 'group:beta'"),
    ("nodes label group:alpha limit 50", "nodes_list", f"'{VISIBLE}', NULL, false, NULL, NULL, NULL, 51, 'group:alpha'"),
    ("nodes label group:beta limit 50", "nodes_list", f"'{VISIBLE}', NULL, false, NULL, NULL, NULL, 51, 'group:beta'"),
]


def json_documents(text):
    decoder, position, found = json.JSONDecoder(), 0, []
    while (position := text.find("[", position)) >= 0:
        value, position = decoder.raw_decode(text, position)
        found.append(value)
    return found


def measure(url, runs):
    sql = statements()
    prepared = "".join(f"PREPARE {name} AS {text};\n" for name, text in sql.items())
    results = []
    for title, name, args in CASES:
        for mode in ("force_custom_plan",) + (("force_generic_plan",) if name == "nodes_list" else ()):
            setup = f"SET plan_cache_mode={mode};\n{prepared}"
            timed = "".join(
                f"EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON, FORMAT JSON) EXECUTE {name}({args});\n"
                for _ in range(runs)
            )
            times = [plan[0]["Execution Time"] for plan in json_documents(psql(url, setup + timed))]
            plan = psql(url, setup + f"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) EXECUTE {name}({args});\n")
            results.append({
                "case": title, "plan_cache_mode": mode, "runs": runs,
                "median_ms": round(statistics.median(times), 3),
                "max_ms": round(max(times), 3),
                "plan": plan.rstrip("\n").split("\n"),
            })
            print(f"{title} [{mode}]: median {statistics.median(times):.2f} ms", file=sys.stderr)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--admin-url", required=True)
    parser.add_argument("--database", default="aq_graph_label_bench")
    parser.add_argument("--schema", type=int, required=True, help="apply migrations 0001..N")
    parser.add_argument("--runs", type=int, default=15)
    parser.add_argument("--out", required=True)
    parser.add_argument("--keep", action="store_true", help="reuse an existing seeded database")
    args = parser.parse_args()
    url = args.admin_url.rsplit("/", 1)[0] + "/" + args.database
    if not args.keep:
        psql(args.admin_url, f"DROP DATABASE IF EXISTS {args.database};\nCREATE DATABASE {args.database};\n")
        for path in sorted((ROOT / "migrations").glob("*.sql"))[: args.schema]:
            psql(url, path.read_text(), single=True)
        psql(url, SEED)
    else:
        for path in sorted((ROOT / "migrations").glob("*.sql"))[: args.schema]:
            if int(path.name[:4]) > int(psql(url, "SELECT coalesce(max(version),0) FROM bench_schema").strip() or 0):
                psql(url, path.read_text(), single=True)
        psql(url, "ANALYZE nodes;")
    psql(url, f"CREATE TABLE IF NOT EXISTS bench_schema(version int); DELETE FROM bench_schema; INSERT INTO bench_schema VALUES ({args.schema});")
    report = {
        "schema": args.schema,
        "server": psql(url, "SHOW server_version").strip(),
        "fixture": json.loads(psql(url, DISTRIBUTION)),
        "results": measure(url, args.runs),
    }
    pathlib.Path(args.out).write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
