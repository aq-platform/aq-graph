//! Derived ready state survives backfill and every underlying SQL mutation path.
use aq_graph::{domain::*, store::Store};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
async fn projection_backfill_and_mutations_match_source_without_changing_history() {
    let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let schema = format!("ready_projection_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema}; SET LOCAL search_path TO {schema},pg_catalog"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    install_migrations(&mut tx, 7).await;
    seed_backfill_fixture(&mut tx).await;
    let before: serde_json::Value = sqlx::query_scalar("SELECT jsonb_build_object('nodes',(SELECT jsonb_agg(to_jsonb(n) ORDER BY id) FROM nodes n),'revisions',(SELECT jsonb_agg(to_jsonb(r)) FROM node_revisions r),'history',(SELECT jsonb_agg(to_jsonb(h)) FROM history_entries h))").fetch_one(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../migrations/0008_ready_projection.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();
    let after: serde_json::Value = sqlx::query_scalar("SELECT jsonb_build_object('nodes',(SELECT jsonb_agg(to_jsonb(n) ORDER BY id) FROM nodes n),'revisions',(SELECT jsonb_agg(to_jsonb(r)) FROM node_revisions r),'history',(SELECT jsonb_agg(to_jsonb(h)) FROM history_entries h))").fetch_one(&mut *tx).await.unwrap();
    assert_eq!(before, after);
    let guards_before: Vec<i64> =
        sqlx::query_scalar("SELECT guard FROM node_ready_projection ORDER BY node_id")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    sqlx::raw_sql("UPDATE nodes SET title='Body-only edit',task_state=task_state,deleted=deleted,retired=retired").execute(&mut *tx).await.unwrap();
    let guards_after: Vec<i64> =
        sqlx::query_scalar("SELECT guard FROM node_ready_projection ORDER BY node_id")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(
        guards_before, guards_after,
        "ordinary persisted content must not churn projection rows"
    );
    for mutation in [
        "SELECT 1",
        "UPDATE nodes SET deleted=true WHERE id='00000000-0000-0000-0000-000000000003'",
        "UPDATE nodes SET deleted=false WHERE id='00000000-0000-0000-0000-000000000003'",
        "UPDATE edges SET source='00000000-0000-0000-0000-000000000002'",
        "UPDATE edges SET target='00000000-0000-0000-0000-000000000004'",
        "UPDATE edges SET deleted=true",
        "UPDATE edges SET deleted=false",
        "UPDATE edges SET edge_type='blocks'",
        "UPDATE edges SET edge_type='parent-child'",
        "UPDATE nodes SET retired=true,retirement_reason='projection test',task_state='draft' WHERE id='00000000-0000-0000-0000-000000000002'",
        "DELETE FROM edges",
        "INSERT INTO edges(id,workspace_id,source,target,edge_type,version,created_at) VALUES('00000000-0000-0000-0000-000000000011','00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000003','parent-child',1,clock_timestamp())",
        "UPDATE nodes SET deleted=true WHERE id IN ('00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000004')",
        "UPDATE nodes SET deleted=false WHERE deleted",
    ] {
        sqlx::raw_sql(mutation).execute(&mut *tx).await.unwrap();
        let valid: bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM nodes n FULL JOIN node_ready_projection p ON p.workspace_id=n.workspace_id AND p.node_id=n.id WHERE n.id IS NULL OR p.node_id IS NULL OR p.eligible IS DISTINCT FROM (n.kind='task' AND n.task_state='active' AND NOT n.deleted AND NOT n.retired) OR p.live_child_count IS DISTINCT FROM (SELECT count(*) FROM edges e JOIN nodes c ON c.workspace_id=e.workspace_id AND c.id=e.target WHERE e.workspace_id=n.workspace_id AND e.source=n.id AND e.edge_type='parent-child' AND NOT e.deleted AND NOT c.deleted))").fetch_one(&mut *tx).await.unwrap();
        assert!(valid, "projection drift after {mutation}");
    }
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn concurrent_child_lifecycle_and_edges_serialize_without_lost_counts() {
    let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").unwrap();
    let store = Store::connect(&url, 4).await.unwrap();
    store.migrate().await.unwrap();
    let workspace = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let child = Uuid::new_v4();
    sqlx::query("INSERT INTO workspaces(id) VALUES($1)")
        .bind(workspace)
        .execute(&store.pool)
        .await
        .unwrap();
    for id in [parent, child] {
        sqlx::query("INSERT INTO nodes(id,workspace_id,kind,version,content_revision,title,body,acceptance_criteria,task_state,content_type,verification,created_at,updated_at) VALUES($1,$2,'task',1,1,'Concurrent task','','','active','note','unverified',clock_timestamp(),clock_timestamp())")
            .bind(id).bind(workspace).execute(&store.pool).await.unwrap();
    }
    // Hold the edge contribution guard, then race deletion. The latter must
    // observe the newly committed edge and remove exactly its contribution.
    let edge = Uuid::new_v4();
    let mut tx = store.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO edges(id,workspace_id,source,target,edge_type,version,created_at) VALUES($1,$2,$3,$4,'parent-child',1,clock_timestamp())")
        .bind(edge).bind(workspace).bind(parent).bind(child).execute(&mut *tx).await.unwrap();
    race_with_held_lock(
        &store.pool,
        tx,
        "UPDATE nodes SET deleted=true WHERE id=$1",
        child,
    )
    .await;
    assert_live_child_count(&store.pool, workspace, parent, 0).await;
    // Reverse the overlap: resurrection owns the guard before edge deletion.
    let mut tx = store.pool.begin().await.unwrap();
    sqlx::query("UPDATE nodes SET deleted=false WHERE id=$1")
        .bind(child)
        .execute(&mut *tx)
        .await
        .unwrap();
    race_with_held_lock(&store.pool, tx, "DELETE FROM edges WHERE id=$1", edge).await;
    assert_live_child_count(&store.pool, workspace, parent, 0).await;
    sqlx::query("DELETE FROM nodes WHERE workspace_id=$1")
        .bind(workspace)
        .execute(&store.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM workspaces WHERE id=$1")
        .bind(workspace)
        .execute(&store.pool)
        .await
        .unwrap();
}

async fn wait_for_blocker(pool: &sqlx::PgPool, waiter: i32, owner: i32) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar("SELECT $2 = ANY(pg_blocking_pids($1))")
                .bind(waiter)
                .bind(owner)
                .fetch_one(pool)
                .await
                .unwrap();
            if blocked {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("competing mutation must reach the held database lock");
}

#[tokio::test]
async fn administrative_check_and_rebuild_repair_missing_and_corrupt_rows() {
    let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let schema = format!("ready_rebuild_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema},pg_catalog; BEGIN;"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    install_migrations(&mut conn, 8).await;
    seed_rebuild_fixture(&mut conn).await;
    let snapshot = "SELECT jsonb_build_object('nodes',(SELECT jsonb_agg(to_jsonb(n) ORDER BY id) FROM nodes n),'revisions',(SELECT jsonb_agg(to_jsonb(r) ORDER BY node_id,revision) FROM node_revisions r),'history',(SELECT jsonb_agg(to_jsonb(h) ORDER BY sequence) FROM history_entries h))";
    let before: serde_json::Value = sqlx::query_scalar(snapshot)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let check = include_str!("../scripts/check-ready-projection.sql");
    assert!(
        sqlx::query(check)
            .fetch_all(&mut *conn)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::raw_sql("UPDATE node_ready_projection SET live_child_count=99,eligible=false WHERE node_id='00000000-0000-0000-0000-000000000001'; DELETE FROM node_ready_projection WHERE node_id='00000000-0000-0000-0000-000000000003';").execute(&mut *conn).await.unwrap();
    assert_eq!(
        sqlx::query(check)
            .fetch_all(&mut *conn)
            .await
            .unwrap()
            .len(),
        2
    );
    // Execute the actual standalone administrative script, including its lock,
    // transaction boundaries and ANALYZE, on this private schema connection.
    sqlx::raw_sql(include_str!("../scripts/rebuild-ready-projection.sql"))
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(
        sqlx::query(check)
            .fetch_all(&mut *conn)
            .await
            .unwrap()
            .is_empty()
    );
    let after: serde_json::Value = sqlx::query_scalar(snapshot)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(before, after);
    sqlx::raw_sql(&format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
}

async fn install_migrations(connection: &mut sqlx::PgConnection, version: usize) {
    for migration in [
        include_str!("../migrations/0001_initial.sql"),
        include_str!("../migrations/0002_workspace_credential_scope.sql"),
        include_str!("../migrations/0003_knowledge_pagination.sql"),
        include_str!("../migrations/0004_graph_contract.sql"),
        include_str!("../migrations/0005_knowledge_contract.sql"),
        include_str!("../migrations/0006_unified_revisions.sql"),
        include_str!("../migrations/0007_shared_node_fields.sql"),
        include_str!("../migrations/0008_ready_projection.sql"),
        include_str!("../migrations/0009_task_list_recency.sql"),
        include_str!("../migrations/0010_first_ready.sql"),
    ]
    .into_iter()
    .take(version)
    {
        sqlx::raw_sql(migration)
            .execute(&mut *connection)
            .await
            .unwrap();
    }
}

async fn race_with_held_lock(
    pool: &sqlx::PgPool,
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    statement: &'static str,
    target: Uuid,
) {
    let owner: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let mut competing = pool.acquire().await.unwrap();
    let waiter: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *competing)
        .await
        .unwrap();
    let deletion = tokio::spawn(async move {
        sqlx::query(statement)
            .bind(target)
            .execute(&mut *competing)
            .await
            .unwrap();
    });
    wait_for_blocker(pool, waiter, owner).await;
    tx.commit().await.unwrap();
    deletion.await.unwrap();
}

async fn assert_live_child_count(
    pool: &sqlx::PgPool,
    workspace: Uuid,
    parent: Uuid,
    expected: i64,
) {
    let count: i64 = sqlx::query_scalar(
        "SELECT live_child_count FROM node_ready_projection WHERE workspace_id=$1 AND node_id=$2",
    )
    .bind(workspace)
    .bind(parent)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(count, expected);
}

async fn seed_rebuild_fixture(connection: &mut sqlx::PgConnection) {
    seed_tasks(connection, 3, "Repair task", Uuid::from_u128(2)).await;
    sqlx::raw_sql("INSERT INTO change_sets(id,workspace_id,actor_id,operations,status) VALUES('00000000-0000-0000-0000-000000000020','00000000-0000-0000-0000-000000000001','repair-test','[]','applied');
INSERT INTO node_revisions(workspace_id,node_id,revision,snapshot,actor_id,operation,change_set_id) SELECT workspace_id,id,1,to_jsonb(n)-'search_document','repair-test','created','00000000-0000-0000-0000-000000000020' FROM nodes n;
INSERT INTO history_entries(workspace_id,node_ids,entry_id,category,actor_id,operation,change_set_id,data) SELECT workspace_id,ARRAY[id],gen_random_uuid(),'revision','repair-test','created','00000000-0000-0000-0000-000000000020',to_jsonb(n)-'search_document' FROM nodes n;
COMMIT;")
        .execute(&mut *connection).await.unwrap();
}

async fn seed_backfill_fixture(connection: &mut sqlx::PgConnection) {
    seed_tasks(connection, 5, "Task", Uuid::from_u128(3)).await;
    let change = Uuid::new_v4();
    sqlx::query("INSERT INTO change_sets(id,workspace_id,actor_id,operations,status) VALUES($1,'00000000-0000-0000-0000-000000000001','migration-test','[]','applied')").bind(change).execute(&mut *connection).await.unwrap();
    sqlx::query("INSERT INTO node_revisions(workspace_id,node_id,revision,snapshot,actor_id,operation,change_set_id) SELECT workspace_id,id,1,to_jsonb(n)-'search_document','migration-test','created',$1 FROM nodes n").bind(change).execute(&mut *connection).await.unwrap();
    sqlx::query("INSERT INTO history_entries(workspace_id,node_ids,entry_id,category,actor_id,operation,change_set_id,data) SELECT workspace_id,ARRAY[id],gen_random_uuid(),'revision','migration-test','created',$1,to_jsonb(n)-'search_document' FROM nodes n").bind(change).execute(&mut *connection).await.unwrap();
}

async fn seed_tasks(connection: &mut sqlx::PgConnection, count: i32, title: &str, child: Uuid) {
    let workspace = Uuid::from_u128(1);
    sqlx::query("INSERT INTO workspaces(id) VALUES($1)")
        .bind(workspace)
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO nodes(id,workspace_id,kind,version,content_revision,title,body,acceptance_criteria,task_state,content_type,verification,created_at,updated_at)
                 SELECT lpad(to_hex(g),32,'0')::uuid,$1,'task',1,1,$2,'','','active','note','unverified',clock_timestamp(),clock_timestamp()
                 FROM generate_series(1,$3) g")
        .bind(workspace).bind(title).bind(count).execute(&mut *connection).await.unwrap();
    sqlx::query("INSERT INTO edges(id,workspace_id,source,target,edge_type,version,created_at)
                 VALUES('00000000-0000-0000-0000-000000000010',$1,$1,$2,'parent-child',1,clock_timestamp())")
        .bind(workspace).bind(child).execute(&mut *connection).await.unwrap();
}

struct TerminalChildren {
    store: Store,
    principal: Principal,
    parent: Uuid,
    children: Vec<Uuid>,
    edges: Vec<Uuid>,
}

impl TerminalChildren {
    async fn new(count: usize) -> Self {
        let url =
            std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
        let store = Store::connect(&url, 8).await.unwrap();
        store.migrate().await.unwrap();
        let workspace = Uuid::new_v4();
        let token = format!("terminal-children-{}", Uuid::new_v4());
        store.bootstrap(workspace, "tester", &token).await.unwrap();
        let fixture = Self {
            principal: store.authenticate(&token, workspace).await.unwrap(),
            store,
            parent: Uuid::new_v4(),
            children: (0..count).map(|_| Uuid::new_v4()).collect(),
            edges: (0..count).map(|_| Uuid::new_v4()).collect(),
        };
        let mut ops = vec![active_task(fixture.parent)];
        for (&child, &edge) in fixture.children.iter().zip(&fixture.edges) {
            ops.push(active_task(child));
            ops.push(json!({"op":"add_edge","id":edge,"source":fixture.parent,"target":child,"edge_type":"parent-child"}));
        }
        fixture.apply("seed", ops).await.unwrap();
        assert_parent_readiness(
            &fixture.store,
            &fixture.principal,
            fixture.parent,
            count as i64,
        )
        .await;
        fixture
    }

    async fn apply(&self, key: &str, ops: Vec<Value>) -> Result<MutationResult> {
        self.store
            .mutate(
                &self.principal,
                serde_json::from_value(json!({"idempotency_key":key,"operations":ops})).unwrap(),
            )
            .await
    }

    async fn node(&self, id: Uuid) -> Node {
        self.store.get_node(&self.principal, id).await.unwrap()
    }

    async fn assert_retired(&self, index: usize) {
        let (deleted, version, removals): (bool, i64, i64) = sqlx::query_as(
            "SELECT e.deleted,e.version,(SELECT count(*) FROM history_entries h
             WHERE h.workspace_id=e.workspace_id AND h.category='edge' AND h.operation='removed'
               AND h.data->>'id'=e.id::text AND h.data->>'version'=e.version::text)
             FROM edges e WHERE workspace_id=$1 AND id=$2",
        )
        .bind(self.principal.workspace_id)
        .bind(self.edges[index])
        .fetch_one(&self.store.pool)
        .await
        .unwrap();
        assert_eq!((deleted, version, removals), (true, 2, 1));
    }

    async fn first_ready(&self) -> Option<DateTime<Utc>> {
        sqlx::query_scalar(
            "SELECT first_ready_at FROM task_first_ready WHERE workspace_id=$1 AND node_id=$2",
        )
        .bind(self.principal.workspace_id)
        .bind(self.parent)
        .fetch_one(&self.store.pool)
        .await
        .unwrap()
    }
}

fn active_task(id: Uuid) -> Value {
    json!({"op":"create_node","id":id,"kind":"task","title":"Task","task_state":"active"})
}

fn child_transition(child: &Node, terminal: &str) -> Value {
    if terminal == "deleted" {
        json!({"op":"delete_node","id":child.id,"expected_version":child.version})
    } else {
        json!({"op":"update_node","id":child.id,"expected_version":child.version,"patch":{"task_state":terminal}})
    }
}

async fn assert_parent_readiness(
    store: &Store,
    principal: &Principal,
    parent: Uuid,
    children: i64,
) {
    let links = store
        .relationships(
            principal,
            parent,
            RelationshipQuery {
                edge_type: Some(EdgeType::ParentChild),
                direction: RelationshipDirection::Outgoing,
                limit: 10,
                cursor: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(links.total, children, "live edges behind has_live_children");
    assert_live_child_count(&store.pool, principal.workspace_id, parent, children).await;
    let readiness = store
        .readiness(principal, parent, ReadinessQuery { limit: 10 })
        .await
        .unwrap();
    assert_eq!(readiness.total_blockers, 0);
    assert_eq!(readiness.ready, children == 0);
}

async fn assert_terminal_child_releases_parent(terminal: &str) {
    let fixture = TerminalChildren::new(1).await;
    let parent_before = fixture.node(fixture.parent).await;
    let child = fixture.node(fixture.children[0]).await;
    fixture
        .apply("transition", vec![child_transition(&child, terminal)])
        .await
        .unwrap();
    fixture.assert_retired(0).await;
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 0).await;
    let parent_after = fixture.node(fixture.parent).await;
    assert_eq!(parent_after.version, parent_before.version);
    assert_eq!(
        parent_after.content_revision,
        parent_before.content_revision
    );
}

#[tokio::test]
async fn completed_child_edge_is_retired_and_parent_is_ready() {
    assert_terminal_child_releases_parent("completed").await;
}

#[tokio::test]
async fn canceled_child_edge_is_retired_and_parent_is_ready() {
    assert_terminal_child_releases_parent("canceled").await;
}

#[tokio::test]
async fn deleted_child_edge_is_retired_and_parent_is_ready() {
    assert_terminal_child_releases_parent("deleted").await;
}

#[tokio::test]
async fn parent_waits_until_both_children_are_terminal() {
    let fixture = TerminalChildren::new(2).await;
    let first = fixture.node(fixture.children[0]).await;
    let second = fixture.node(fixture.children[1]).await;
    let cancel = child_transition(&first, "canceled");
    let rollback = fixture
        .apply(
            "rollback",
            vec![
                cancel.clone(),
                child_transition(&fixture.node(fixture.parent).await, "completed"),
            ],
        )
        .await;
    assert!(matches!(rollback, Err(Error::Conflict(message)) if message.contains("open child")));
    assert_eq!(
        fixture.node(first.id).await.task_state,
        Some(TaskState::Active)
    );
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 2).await;

    fixture.apply("first-terminal", vec![cancel]).await.unwrap();
    fixture.assert_retired(0).await;
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 1).await;
    assert_eq!(fixture.first_ready().await, None);

    let draft = fixture
        .store
        .create_draft(
            &fixture.principal,
            serde_json::from_value(
                json!({"name":"Complete last child","idempotency_key":"second-terminal",
            "operations":[child_transition(&second, "completed")]}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let draft_id = serde_json::from_value(draft["id"].clone()).unwrap();
    let preview = fixture
        .store
        .validate_draft(&fixture.principal, draft_id)
        .await
        .unwrap();
    let edge_changes = preview["preview"]["edges"].as_array().unwrap();
    assert_eq!(edge_changes.len(), 1);
    assert_eq!(edge_changes[0]["id"], json!(fixture.edges[1]));
    assert_eq!(edge_changes[0]["before"]["deleted"], false);
    assert_eq!(edge_changes[0]["after"]["deleted"], true);
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 1).await;
    fixture
        .store
        .apply_draft(&fixture.principal, draft_id, "apply-second-terminal")
        .await
        .unwrap();
    fixture.assert_retired(1).await;
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 0).await;
    assert!(fixture.first_ready().await.is_some());
}

#[tokio::test]
async fn concurrent_terminal_siblings_release_parent_once_without_writer_conflicts() {
    let fixture = TerminalChildren::new(2).await;
    let parent = fixture.node(fixture.parent).await;
    let independent = Uuid::new_v4();
    fixture
        .apply("seed-independent", vec![active_task(independent)])
        .await
        .unwrap();
    let first_op = child_transition(&fixture.node(fixture.children[0]).await, "completed");
    let second_op = child_transition(&fixture.node(fixture.children[1]).await, "deleted");

    // Queue both terminal writers on the parent's projection row. That
    // guarantees overlap without holding a lock on the parent's node row.
    let mut lock = fixture.store.pool.begin().await.unwrap();
    let owner: i32 = sqlx::query_scalar("SELECT pg_backend_pid() FROM node_ready_projection WHERE workspace_id=$1 AND node_id=$2 FOR UPDATE")
        .bind(fixture.principal.workspace_id)
        .bind(parent.id)
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let concurrent_edit = async {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let blocked: i64 = sqlx::query_scalar(
                    "WITH RECURSIVE waiting(pid) AS (
                        SELECT $1::int UNION
                        SELECT a.pid FROM pg_stat_activity a JOIN waiting w
                        ON w.pid=ANY(pg_blocking_pids(a.pid))
                     ) SELECT count(*)-1 FROM waiting",
                )
                .bind(owner)
                .fetch_one(&fixture.store.pool)
                .await
                .unwrap();
                if blocked == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both sibling transitions must reach the projection lock");

        let edit = fixture.apply("independent-writer", vec![
            json!({"op":"update_node","id":parent.id,"expected_version":parent.version,"patch":{"title":"Parent edit"}}),
            json!({"op":"update_node","id":independent,"expected_version":1,"patch":{"title":"Other task edit"}}),
        ]).await;
        lock.commit().await.unwrap();
        edit.unwrap();
    };
    let (first, second, ()) = tokio::join!(
        fixture.apply("finish-first", vec![first_op.clone()]),
        fixture.apply("delete-second", vec![second_op.clone()]),
        concurrent_edit,
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_parent_readiness(&fixture.store, &fixture.principal, parent.id, 0).await;
    let first_ready = fixture.first_ready().await.unwrap();
    let edited = fixture.node(parent.id).await;
    assert_eq!(edited.version, parent.version + 1);
    assert_eq!(edited.title, "Parent edit");
    assert_eq!(fixture.node(independent).await.title, "Other task edit");

    assert_eq!(
        fixture
            .apply("finish-first", vec![first_op])
            .await
            .unwrap()
            .change_set_id,
        first.change_set_id
    );
    assert_eq!(
        fixture
            .apply("delete-second", vec![second_op])
            .await
            .unwrap()
            .change_set_id,
        second.change_set_id
    );
    fixture.assert_retired(0).await;
    fixture.assert_retired(1).await;
    assert_eq!(fixture.first_ready().await, Some(first_ready));
}

#[tokio::test]
async fn restoring_terminal_lifecycle_retires_parent_edge_and_terminal_child_cannot_reattach() {
    let fixture = TerminalChildren::new(1).await;
    let child = fixture.node(fixture.children[0]).await;
    fixture
        .apply("complete", vec![child_transition(&child, "completed")])
        .await
        .unwrap();
    let completed = fixture.node(child.id).await;
    let attach = |version| json!({"op":"set_parent","id":child.id,"expected_version":version,"parent_id":fixture.parent});
    let denied = fixture
        .apply("attach-terminal", vec![attach(completed.version)])
        .await;
    assert!(matches!(denied, Err(Error::Conflict(message)) if message.contains("terminal child")));

    fixture
        .apply("reopen", vec![child_transition(&completed, "active")])
        .await
        .unwrap();
    fixture
        .apply("attach-reopened", vec![attach(completed.version + 1)])
        .await
        .unwrap();
    let reopened = fixture.node(child.id).await;
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 1).await;
    fixture
        .apply(
            "restore",
            vec![
                json!({"op":"restore_node","id":child.id,"expected_version":reopened.version,
               "revision":completed.content_revision,"include_lifecycle":true}),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.node(child.id).await.task_state,
        Some(TaskState::Completed)
    );
    assert_parent_readiness(&fixture.store, &fixture.principal, fixture.parent, 0).await;
}

#[tokio::test]
async fn migration_0011_reconciles_both_stuck_parent_shapes_idempotently() {
    let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let store = Store { pool };
    let schema = format!("terminal_children_{}", Uuid::new_v4().simple());
    let workspace = Uuid::new_v4();
    let principal = Principal {
        workspace_id: workspace,
        actor_id: "migration-test".into(),
        capability: Capability::Admin,
    };
    // Use the reported prefixes with synthetic suffixes. The migration finds
    // the production identities by joining each edge to its actual child.
    let fixture = [
        ("733b6eff", "eb1267c2", "2abfaa3a", "canceled"),
        ("45b196e7", "6ce8e1fe", "04698699", "completed"),
        ("45b196e7", "45f871c5", "431dd39c", "completed"),
    ];
    let id = |prefix| Uuid::parse_str(&format!("{prefix}-0000-4000-8000-000000000000")).unwrap();
    let parents = [id("733b6eff"), id("45b196e7")];
    let mut conn = store.pool.acquire().await.unwrap();
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema},pg_catalog; BEGIN;"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    install_migrations(&mut conn, 10).await;
    // Hold back 0011 for the before/after checks. Install the independent
    // schema needed by today's readiness query on both sides of the test.
    for migration in [
        include_str!("../migrations/0012_label_membership_index.sql"),
        include_str!("../migrations/0013_cross_project_dependencies.sql"),
    ] {
        sqlx::raw_sql(migration).execute(&mut *conn).await.unwrap();
    }
    sqlx::query("INSERT INTO workspaces(id) VALUES($1)")
        .bind(workspace)
        .execute(&mut *conn)
        .await
        .unwrap();
    let mut nodes: Vec<_> = parents
        .into_iter()
        .map(|parent| (parent, "active"))
        .collect();
    nodes.extend(
        fixture
            .iter()
            .map(|&(_, child, _, state)| (id(child), state)),
    );
    for (node, state) in nodes {
        sqlx::query("INSERT INTO nodes(id,workspace_id,kind,version,content_revision,title,body,acceptance_criteria,task_state,created_at,updated_at)
                     VALUES($1,$2,'task',1,1,'Legacy task','','',$3,now(),now())")
            .bind(node).bind(workspace).bind(state).execute(&mut *conn).await.unwrap();
    }
    for (parent, child, edge, _) in fixture {
        sqlx::query(
            "INSERT INTO edges(id,workspace_id,source,target,edge_type,version,created_at)
                     VALUES($1,$2,$3,$4,'parent-child',1,now())",
        )
        .bind(id(edge))
        .bind(workspace)
        .bind(id(parent))
        .bind(id(child))
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    drop(conn);
    for (parent, children) in parents.into_iter().zip([1, 2]) {
        assert_parent_readiness(&store, &principal, parent, children).await;
    }

    let migration = include_str!("../migrations/0011_retire_terminal_child_edges.sql");
    let snapshot = "SELECT jsonb_build_object(
        'nodes',(SELECT jsonb_agg(to_jsonb(n) ORDER BY id) FROM nodes n),
        'edges',(SELECT jsonb_agg(to_jsonb(e) ORDER BY id) FROM edges e),
        'versions',(SELECT jsonb_agg(to_jsonb(v) ORDER BY id,version) FROM edge_versions v),
        'history',(SELECT jsonb_agg(to_jsonb(h) ORDER BY sequence) FROM history_entries h),
        'changes',(SELECT jsonb_agg(to_jsonb(c) ORDER BY id) FROM change_sets c),
        'projection',(SELECT jsonb_agg(to_jsonb(p) ORDER BY node_id) FROM node_ready_projection p),
        'clocks',(SELECT jsonb_agg(to_jsonb(f) ORDER BY node_id) FROM task_first_ready f))";
    let mut previous = None;
    for _ in 0..2 {
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        for parent in parents {
            assert_parent_readiness(&store, &principal, parent, 0).await;
        }
        let state: Value = sqlx::query_scalar(snapshot)
            .fetch_one(&store.pool)
            .await
            .unwrap();
        if let Some(before) = previous {
            assert_eq!(
                state, before,
                "the second migration run must change nothing"
            );
        } else {
            for edge in state["edges"].as_array().unwrap() {
                assert_eq!(edge["deleted"], true);
                assert_eq!(edge["version"], 2);
            }
            assert_eq!(state["versions"].as_array().unwrap().len(), 3);
            assert_eq!(state["history"].as_array().unwrap().len(), 3);
            assert_eq!(state["changes"].as_array().unwrap().len(), 1);
            assert!(
                sqlx::query(include_str!("../scripts/check-ready-projection.sql"))
                    .fetch_all(&store.pool)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        previous = Some(state);
    }
    sqlx::raw_sql(&format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    ))
    .execute(&store.pool)
    .await
    .unwrap();
}
