//! Read pagination stays identical across custom/generic prepared plans and workspaces.
use aq_graph::{domain::*, store::Store};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

#[path = "read_query_contracts/cross_project.rs"]
mod cross_project;
#[path = "read_query_contracts/label_reads.rs"]
mod label_reads;

/// Serializes the bulk fixture writes in this binary. Concurrent bulk writes
/// on a small CI runner push individual mutations past their 6 s timeout
/// (`Error::Overloaded`); the reads under test still run concurrently.
static BULK_WRITES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Fixture {
    store: Store,
    p: Principal,
    token: String,
    ids: Vec<Uuid>,
}

async fn graph_get(f: &Fixture, path: &str, expected: StatusCode) -> Value {
    let response = aq_graph::service::router(f.store.clone())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/workspaces/{}{path}", f.p.workspace_id))
                .header("authorization", format!("Bearer {}", f.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, expected, "{value}");
    value
}

#[tokio::test]
async fn many_relationships_page_all_500_and_summarize_blockers_without_context() {
    let f = Fixture::empty().await;
    let task = Uuid::new_v4();
    let mut blockers: Vec<_> = (0..500).map(|_| Uuid::new_v4()).collect();
    blockers.sort_unstable();
    let bulk = BULK_WRITES.lock().await;
    f.apply(vec![json!({"op":"create_node","id":task,"kind":"task","title":"Many prerequisites","task_state":"active"})]).await;
    for chunk in blockers.chunks(50) {
        f.apply(chunk.iter().map(|id| json!({"op":"create_node","id":id,"kind":"task","title":"Prerequisite","task_state":"completed"})).collect()).await;
    }
    // Each add_edge re-snapshots every incoming blocks edge of the target
    // (revision link sets), so a batch's cost grows with the edges already
    // present. Small batches keep every mutation well under its 6 s timeout
    // on slow CI runners.
    for chunk in blockers.chunks(10) {
        f.apply(
            chunk
                .iter()
                .map(|id| json!({"op":"add_edge","source":id,"target":task,"edge_type":"blocks"}))
                .collect(),
        )
        .await;
    }
    let outgoing = Uuid::new_v4();
    f.apply(vec![
        json!({"op":"create_node","id":outgoing,"kind":"task","title":"Downstream","task_state":"active"}),
        json!({"op":"add_edge","source":task,"target":outgoing,"edge_type":"blocks"}),
        json!({"op":"add_edge","source":blockers[0],"target":task,"edge_type":"references"}),
    ]).await;
    drop(bulk);
    let route = format!("/nodes/{task}");
    let mut found = Vec::<Edge>::new();
    let mut cursor = String::new();
    loop {
        let page = graph_get(
            &f,
            &format!("{route}/relationships?edge_type=blocks&direction=incoming&limit=73{cursor}"),
            StatusCode::OK,
        )
        .await;
        let page: RelationshipPage = serde_json::from_value(page).unwrap();
        assert_eq!(page.total, 500);
        assert!(page.items.len() <= 73);
        found.extend(page.items);
        assert!(found.len() <= 500, "cursor must advance");
        let Some(next) = page.next_cursor else { break };
        cursor = format!("&cursor={next}");
    }
    assert_eq!(found.len(), 500);
    assert!(found.windows(2).all(|pair| pair[0].id < pair[1].id));
    let mut sources: Vec<_> = found.iter().map(|e| e.source).collect();
    sources.sort_unstable();
    assert_eq!(sources, blockers);
    let empty = graph_get(
        &f,
        &format!(
            "{route}/relationships?edge_type=blocks&direction=incoming&cursor={}",
            found.last().unwrap().id
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(empty["total"], 500);
    assert_eq!(empty["items"], json!([]));
    assert!(empty["next_cursor"].is_null());
    let all = graph_get(
        &f,
        &format!("{route}/relationships?limit=1"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(all["total"], 502);
    let outgoing_page = graph_get(
        &f,
        &format!("{route}/relationships?direction=outgoing&edge_type=blocks"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(outgoing_page["total"], 1);
    assert_eq!(outgoing_page["items"][0]["target"], json!(outgoing));

    let summary = graph_get(&f, &format!("{route}/readiness"), StatusCode::OK).await;
    assert_eq!(
        summary,
        json!({"ready":true,"total_blockers":500,"satisfied_blockers":500,"unsatisfied_blocker_ids":[],"unsatisfied_blockers_truncated":false})
    );
    let last = *blockers.last().unwrap();
    let version = f.store.get_node(&f.p, last).await.unwrap().version;
    f.apply(vec![json!({"op":"update_node","id":last,"expected_version":version,"patch":{"task_state":"active"}})]).await;
    let summary = graph_get(&f, &format!("{route}/readiness"), StatusCode::OK).await;
    assert_eq!(
        summary,
        json!({"ready":false,"total_blockers":500,"satisfied_blockers":499,"unsatisfied_blocker_ids":[last],"unsatisfied_blockers_truncated":false})
    );
    for id in &blockers[..2] {
        let version = f.store.get_node(&f.p, *id).await.unwrap().version;
        f.apply(vec![json!({"op":"update_node","id":id,"expected_version":version,"patch":{"task_state":"active"}})]).await;
    }
    let bounded = graph_get(&f, &format!("{route}/readiness?limit=2"), StatusCode::OK).await;
    assert_eq!(bounded["satisfied_blockers"], 497);
    assert_eq!(bounded["unsatisfied_blocker_ids"], json!(&blockers[..2]));
    assert_eq!(bounded["unsatisfied_blockers_truncated"], true);

    for (limit, bytes) in [(50, 1_048_576), (1, 1_048_576), (200, 2048)] {
        let context = graph_get(
            &f,
            &format!("{route}/context?direction=incoming&limit={limit}&max_bytes={bytes}"),
            StatusCode::OK,
        )
        .await;
        assert_eq!(context["truncated"], true);
        assert!(serde_json::to_vec(&context).unwrap().len() <= bytes);
        let edges: Vec<Edge> = serde_json::from_value(context["edges"].clone()).unwrap();
        for (kind, total) in [("blocks", 500), ("references", 1)] {
            let included = edges
                .iter()
                .filter(|e| e.edge_type.as_str() == kind)
                .count() as i64;
            assert_eq!(
                context["omitted_relationships"][kind].as_i64().unwrap_or(0),
                total - included
            );
        }
        assert!(edges.iter().all(|e| e.target == task));
    }
    for query in [
        "limit=0",
        "limit=201",
        "cursor=bad",
        "direction=sideways",
        "edge_type=bad",
        "unknown=true",
    ] {
        graph_get(
            &f,
            &format!("{route}/relationships?{query}"),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    for query in ["limit=0", "limit=201", "unknown=true"] {
        graph_get(
            &f,
            &format!("{route}/readiness?{query}"),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let missing = Uuid::new_v4();
    for endpoint in ["relationships", "readiness"] {
        graph_get(
            &f,
            &format!("/nodes/{missing}/{endpoint}"),
            StatusCode::NOT_FOUND,
        )
        .await;
    }
}

#[tokio::test]
async fn context_omissions_count_unvisited_branches_once_and_respect_depth_and_direction() {
    let f = Fixture::empty().await;
    let ids: Vec<_> = (0..5).map(|_| Uuid::new_v4()).collect();
    f.apply(ids.iter().map(|id| json!({"op":"create_node","id":id,"kind":"task","title":"Neighborhood","task_state":"active"})).collect()).await;
    f.apply(vec![
        json!({"op":"add_edge","source":ids[0],"target":ids[1],"edge_type":"references"}),
        json!({"op":"add_edge","source":ids[0],"target":ids[2],"edge_type":"references"}),
        json!({"op":"add_edge","source":ids[1],"target":ids[3],"edge_type":"references"}),
        json!({"op":"add_edge","source":ids[2],"target":ids[3],"edge_type":"references"}),
        json!({"op":"add_edge","source":ids[3],"target":ids[0],"edge_type":"references"}),
        json!({"op":"add_edge","source":ids[4],"target":ids[0],"edge_type":"blocks"}),
    ])
    .await;
    for (direction, depth, references, blocks) in [
        ("outgoing", 0, 0, 0),
        ("outgoing", 1, 2, 0),
        ("outgoing", 2, 4, 0),
        ("outgoing", 5, 5, 0),
        ("incoming", 1, 1, 1),
        ("both", 5, 5, 1),
    ] {
        for limit in [1, 200] {
            let c = f
                .store
                .context(
                    &f.p,
                    ids[0],
                    ContextQuery {
                        direction: direction.into(),
                        depth,
                        limit,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            for (kind, total) in [("references", references), ("blocks", blocks)] {
                let included = c
                    .edges
                    .iter()
                    .filter(|e| e.edge_type.as_str() == kind)
                    .count() as i64;
                assert_eq!(
                    c.omitted_relationships.get(kind).copied().unwrap_or(0),
                    total - included,
                    "{direction} depth={depth} limit={limit}"
                );
            }
            assert_eq!(c.truncated, limit == 1 && depth > 0);
        }
    }
}

#[tokio::test]
async fn published_openapi_describes_relationships_readiness_and_omissions() {
    let store = Store {
        pool: sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap(),
    };
    let response = aq_graph::service::router(store)
        .oneshot(Request::get("/openapi.json").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(bytes.as_ref(), include_bytes!("../docs/openapi.json"));
    let contract: Value = serde_json::from_slice(&bytes).unwrap();
    for (endpoint, schema) in [
        ("relationships", "RelationshipPage"),
        ("readiness", "ReadinessSummary"),
    ] {
        assert_eq!(
            contract["paths"][format!("/v1/workspaces/{{workspace}}/nodes/{{id}}/{endpoint}")]["get"]
                ["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            format!("#/components/schemas/{schema}")
        );
    }
    assert!(
        contract["components"]["schemas"]["Context"]["properties"]["omitted_relationships"]
            .is_object()
    );
}

#[tokio::test]
async fn relationship_and_readiness_reads_enforce_scope_and_exclude_removed_edges() {
    let f = Fixture::empty().await;
    let foreign = Fixture::empty().await;
    let (task, prerequisite, knowledge, edge) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    f.apply(vec![
        json!({"op":"create_node","id":task,"kind":"task","title":"Dependent","task_state":"active"}),
        json!({"op":"create_node","id":prerequisite,"kind":"task","title":"Canceled prerequisite","task_state":"canceled"}),
        json!({"op":"create_node","id":knowledge,"kind":"knowledge","title":"Reference"}),
        json!({"op":"add_edge","id":edge,"source":prerequisite,"target":task,"edge_type":"blocks"}),
    ]).await;
    let read = |endpoint: &str| format!("/nodes/{task}/{endpoint}");
    let summary = graph_get(&f, &read("readiness"), StatusCode::OK).await;
    assert_eq!(summary["ready"], false);
    assert_eq!(summary["total_blockers"], 1);
    assert_eq!(summary["satisfied_blockers"], 0);
    assert_eq!(summary["unsatisfied_blocker_ids"], json!([prerequisite]));
    for endpoint in ["relationships", "readiness"] {
        graph_get(&foreign, &read(endpoint), StatusCode::NOT_FOUND).await;
        let response = aq_graph::service::router(f.store.clone())
            .oneshot(
                Request::get(format!(
                    "/v1/workspaces/{}/nodes/{task}/{endpoint}",
                    foreign.p.workspace_id
                ))
                .header("authorization", format!("Bearer {}", f.token))
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let response = aq_graph::service::router(f.store.clone())
            .oneshot(
                Request::get(format!(
                    "/v1/workspaces/{}/nodes/{task}/{endpoint}",
                    f.p.workspace_id
                ))
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    graph_get(
        &f,
        &format!("/nodes/{knowledge}/readiness"),
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.apply(vec![
        json!({"op":"remove_edge","id":edge,"expected_version":1}),
    ])
    .await;
    let page = graph_get(&f, &read("relationships"), StatusCode::OK).await;
    assert_eq!(page["total"], 0);
    assert_eq!(page["items"], json!([]));
    let summary = graph_get(&f, &read("readiness"), StatusCode::OK).await;
    assert_eq!(
        summary,
        json!({"ready":true,"total_blockers":0,"satisfied_blockers":0,"unsatisfied_blocker_ids":[],"unsatisfied_blockers_truncated":false})
    );
    let context = graph_get(&f, &read("context"), StatusCode::OK).await;
    assert_eq!(context["omitted_relationships"], json!({}));
    let version = f.store.get_node(&f.p, task).await.unwrap().version;
    f.apply(vec![
        json!({"op":"delete_node","id":task,"expected_version":version}),
    ])
    .await;
    for endpoint in ["relationships", "readiness"] {
        graph_get(&f, &read(endpoint), StatusCode::NOT_FOUND).await;
    }
}
fn fixture_state(index: usize) -> &'static str {
    match index {
        4 | 16 => "draft",
        0..20 => "active",
        20..80 => ["active", "draft", "completed", "canceled"][index % 4],
        _ if index.is_multiple_of(2) => "completed",
        _ => "active",
    }
}

impl Fixture {
    async fn empty() -> Self {
        let url =
            std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
        let store = Store::connect(&url, 1).await.unwrap();
        store.migrate().await.unwrap();
        let workspace = Uuid::new_v4();
        let token = format!("read-contract-{}", Uuid::new_v4());
        store
            .bootstrap(workspace, "read-contract", &token)
            .await
            .unwrap();
        let p = store.authenticate(&token, workspace).await.unwrap();
        Self {
            store,
            p,
            token,
            ids: Vec::new(),
        }
    }
    async fn new() -> Self {
        let mut f = Self::empty().await;
        let _bulk = BULK_WRITES.lock().await;
        f.ids = (0..100).map(|_| Uuid::new_v4()).collect();
        let ops=f.ids.iter().enumerate().map(|(i,id)| {
            let state = fixture_state(i);
            json!({"op":"create_node","id":id,"kind":"task","title":format!("Node {i}"),"body":"payload ".repeat(256),"task_state":state})
        }).collect();
        f.apply(ops).await;
        let mut edges = Vec::new();
        for i in 10..80 {
            if matches!(fixture_state(i), "completed" | "canceled") {
                continue;
            }
            let parent = if i < 20 { i - 10 } else { 10 + (i - 20) % 10 };
            edges.push(json!({"op":"add_edge","source":f.ids[parent],"target":f.ids[i],"edge_type":"parent-child"}));
        }
        for i in 0..10 {
            edges.push(json!({"op":"add_edge","source":f.ids[80+i%2],"target":f.ids[20+i*4],"edge_type":"blocks"}));
        }
        f.apply(edges).await;
        for i in [0, 28] {
            let n = f.store.get_node(&f.p, f.ids[i]).await.unwrap();
            f.apply(vec![json!({"op":"update_node","id":n.id,"expected_version":n.version,"patch":{"retired":true,"retirement_reason":"Read contract archive"}})]).await;
        }
        f.apply(vec![
            json!({"op":"delete_node","id":f.ids[95],"expected_version":1}),
            json!({"op":"create_node","kind":"knowledge","title":"Never a ready task"}),
        ])
        .await;
        f
    }
    async fn apply(&self, ops: Vec<Value>) {
        self.store
            .mutate(
                &self.p,
                serde_json::from_value(
                    json!({"idempotency_key":Uuid::new_v4().to_string(),"operations":ops}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    async fn mode(&self, mode: &str) {
        sqlx::query(&format!("SET plan_cache_mode={mode}"))
            .execute(&self.store.pool)
            .await
            .unwrap();
    }
}

fn work_list_request(body: Value, credential: &str) -> Request<Body> {
    Request::post("/v1/task-list")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {credential}"))
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn read_work_list(app: &axum::Router, token: &str, body: Value) -> Value {
    let response = app
        .clone()
        .oneshot(work_list_request(body, token))
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn seed_workspace_tasks(
    store: &Store,
    workspace: Uuid,
    credential: &str,
    tasks: Vec<(Uuid, &str, &str)>,
) {
    store
        .bootstrap(workspace, "work-list", credential)
        .await
        .unwrap();
    let principal = store.authenticate(credential, workspace).await.unwrap();
    let operations: Vec<_> = tasks.iter().map(|(id, title, state)| json!({"op":"create_node","id":id,"kind":"task","title":title,"body":"private body","task_state":state})).collect();
    store
        .mutate(
            &principal,
            serde_json::from_value(
                json!({"idempotency_key":"task-list-fixture","operations":operations}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn work_list_pages_by_recency_across_only_requested_and_authorized_workspaces() {
    let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
    let store = Store::connect(&url, 2).await.unwrap();
    store.migrate().await.unwrap();
    let token = format!("work-list-{}", Uuid::new_v4());
    let ([alpha, beta, denied], [first, tie, older]) = seed_work_list(&store, &token).await;
    let app = aq_graph::service::router(store);
    let read = |body| read_work_list(&app, &token, body);
    let workspaces = [alpha, beta, denied, alpha];
    let first_page = read(json!({"workspace_ids":workspaces,"limit":1})).await;
    assert_eq!(first_page["items"][0]["id"], json!(first));
    assert_eq!(first_page["unavailable_workspaces"], json!([denied]));
    assert_eq!(first_page["has_more"], true);
    assert!(!first_page.to_string().contains("private body"));
    let rest = read(json!({"workspace_ids":workspaces,"limit":2,"before":[first_page["items"][0]["updated_at"],first]})).await;
    assert_eq!(rest["items"][0]["id"], json!(tie));
    assert_eq!(rest["items"][1]["id"], json!(older));
    assert_eq!(rest["has_more"], false);
    let matches =
        read(json!({"workspace_ids":workspaces,"limit":2,"q":"older gateway","state":"active"}))
            .await;
    assert_eq!(matches["items"].as_array().unwrap().len(), 1);
    assert_eq!(matches["items"][0]["id"], json!(older));
    let refused = app
        .oneshot(work_list_request(
            json!({"workspace_ids":[denied],"limit":1}),
            &token,
        ))
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ready_pages_preserve_leaf_lifecycle_prerequisite_and_scope_rules_for_both_plan_modes() {
    let f = Fixture::new().await;
    let foreign = Fixture::new().await;
    let mut expected: Vec<_> = [52, 68, 72]
        .into_iter()
        .chain((81..100).step_by(2).filter(|i| *i != 95))
        .map(|i| f.ids[i])
        .collect();
    expected.sort_unstable();
    for mode in ["force_custom_plan", "force_generic_plan"] {
        f.mode(mode).await;
        for limit in [1, 3, 200] {
            let mut cursor = None;
            let mut found = Vec::new();
            loop {
                let page = f
                    .store
                    .ready(&f.p, ListQuery { limit, cursor })
                    .await
                    .unwrap();
                assert!(page.items.iter().all(|n|n.workspace_id==f.p.workspace_id && !foreign.ids.contains(&n.id)));
                found.extend(page.items.into_iter().map(|n| n.id));
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
                assert!(found.len() <= expected.len(), "cursor must advance");
            }
            assert_eq!(found, expected, "{mode} limit {limit}");
        }
        for id in f.ids.iter().chain(&foreign.ids).copied() {
            let exact = f.store.ready_task(&f.p, id).await.unwrap();
            let found: Vec<_> = exact.items.into_iter().map(|node| node.id).collect();
            let wanted: Vec<_> = expected.contains(&id).then_some(id).into_iter().collect();
            assert_eq!(found, wanted, "{mode} {id}");
            assert_eq!(exact.next_cursor, None);
            if f.ids.contains(&id) && id != f.ids[95] {
                let summary = f
                    .store
                    .readiness(&f.p, id, ReadinessQuery { limit: 1 })
                    .await
                    .unwrap();
                assert_eq!(summary.ready, expected.contains(&id), "{mode} {id}");
            }
        }
    }

    let app = aq_graph::service::router(f.store);
    let read = |workspace: Uuid, id: Uuid| {
        app.clone().oneshot(
            Request::builder()
                .uri(format!("/v1/workspaces/{workspace}/ready/{id}"))
                .header("authorization", format!("Bearer {}", f.token))
                .header("x-aq-graph-api-version", "1")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let id = *expected.last().unwrap();
    let response = read(f.p.workspace_id, id).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let page: Page<Node> = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        page.items.iter().map(|node| node.id).collect::<Vec<_>>(),
        [id]
    );
    assert!(page.next_cursor.is_none());
    assert_eq!(
        read(foreign.p.workspace_id, foreign.ids[81])
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn history_cursor_pages_preserve_all_incident_events_without_cross_workspace_entries() {
    let f = Fixture::new().await;
    let foreign = Fixture::new().await;
    let id = f.ids[20];
    for i in 0..8 {
        let node = f.store.get_node(&f.p, id).await.unwrap();
        f.apply(vec![json!({"op":"update_node","id":id,"expected_version":node.version,"patch":{"body":format!("Edit {i}")}})]).await;
        foreign.apply(vec![json!({"op":"create_node","kind":"knowledge","title":"Interleaved other workspace"})]).await;
    }
    let expected:Vec<Value>=sqlx::query_scalar("SELECT to_jsonb(h)-'workspace_id'-'node_ids' FROM history_entries h WHERE workspace_id=$1 AND node_ids @> ARRAY[$2]::uuid[] ORDER BY sequence").bind(f.p.workspace_id).bind(id).fetch_all(&f.store.pool).await.unwrap();
    assert!(expected.len() > 10);
    for mode in ["force_custom_plan", "force_generic_plan"] {
        f.mode(mode).await;
        let mut cursor = None;
        let mut found = Vec::new();
        loop {
            let page = f
                .store
                .history(&f.p, id, ListQuery { limit: 3, cursor })
                .await
                .unwrap();
            found.extend(page["items"].as_array().unwrap().iter().cloned());
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
            assert!(found.len() <= expected.len(), "history cursor must advance");
        }
        assert_eq!(found, expected, "{mode}");
        assert!(matches!(
            f.store.history(&foreign.p, id, ListQuery::default()).await,
            Err(Error::NotFound)
        ));
    }
}

async fn seed_work_list(store: &Store, token: &str) -> ([Uuid; 3], [Uuid; 3]) {
    let foreign_token = format!("foreign-{}", Uuid::new_v4());
    let (alpha, beta, omitted, denied) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    let mut tied = [Uuid::new_v4(), Uuid::new_v4()];
    tied.sort_unstable();
    let [tie, first] = tied;
    let older = Uuid::new_v4();
    for (workspace, credential, tasks) in [
        (
            alpha,
            token,
            vec![
                (first, "Completed elsewhere", "completed"),
                (older, "Older gateway", "active"),
            ],
        ),
        (beta, token, vec![(tie, "Current gateway", "active")]),
        (
            omitted,
            token,
            vec![(Uuid::new_v4(), "Unrequested gateway", "active")],
        ),
        (
            denied,
            &foreign_token,
            vec![(Uuid::new_v4(), "Private gateway", "active")],
        ),
    ] {
        seed_workspace_tasks(store, workspace, credential, tasks).await;
    }
    sqlx::query("UPDATE nodes SET updated_at='2026-11-01T10:00:00Z' WHERE id IN ($1,$2)")
        .bind(first)
        .bind(tie)
        .execute(&store.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE nodes SET updated_at='2026-11-01T09:00:00Z' WHERE id=$1")
        .bind(older)
        .execute(&store.pool)
        .await
        .unwrap();
    ([alpha, beta, denied], [first, tie, older])
}

#[tokio::test]
async fn first_ready_evidence_is_opt_in_and_survives_retries_and_class_edits() {
    let f = Fixture::empty().await;
    let blocker = Uuid::new_v4();
    let task = Uuid::new_v4();
    f.apply(vec![
        json!({"op":"create_node","id":blocker,"kind":"task","title":"Prerequisite","task_state":"active"}),
        json!({"op":"create_node","id":task,"kind":"task","title":"Dependent","task_state":"active","metadata":{"aq:work_class":"initial"}}),
        json!({"op":"add_edge","source":blocker,"target":task,"edge_type":"blocks"}),
    ]).await;
    let (before,): (Option<chrono::DateTime<chrono::Utc>>,) = sqlx::query_as(
        "SELECT first_ready_at FROM task_first_ready WHERE workspace_id=$1 AND node_id=$2",
    )
    .bind(f.p.workspace_id)
    .bind(task)
    .fetch_one(&f.store.pool)
    .await
    .unwrap();
    assert_eq!(
        before, None,
        "an intermediate ready state must never start the clock"
    );

    let set_blocker = |version, state| json!({"op":"update_node","id":blocker,"expected_version":version,"patch":{"task_state":state}});
    let earliest = chrono::Utc::now();
    let version = f.store.get_node(&f.p, blocker).await.unwrap().version;
    f.apply(vec![set_blocker(version, "completed")]).await;
    let app = aq_graph::service::router(f.store.clone());
    let read = |with_evidence: bool| {
        let mut request = Request::builder()
            .uri(format!(
                "/v1/workspaces/{}/ready?limit=200",
                f.p.workspace_id
            ))
            .header("authorization", format!("Bearer {}", f.token));
        if with_evidence {
            request = request.header("X-AQ-Graph-First-Ready", "1");
        }
        app.clone().oneshot(request.body(Body::empty()).unwrap())
    };
    let node = |value: Value| {
        value["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["id"] == json!(task))
            .unwrap()
            .clone()
    };
    let plain = read(false)
        .await
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(
        node(serde_json::from_slice(&plain).unwrap())
            .get("first_ready_at")
            .is_none()
    );
    let observed = read(true)
        .await
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let observed = node(serde_json::from_slice(&observed).unwrap());
    let timestamp: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(observed["first_ready_at"].clone()).unwrap();
    assert!(timestamp >= earliest);
    assert_eq!(observed["first_ready_work_class"], "initial");

    let version = f.store.get_node(&f.p, task).await.unwrap().version;
    let blocker_version = f.store.get_node(&f.p, blocker).await.unwrap().version;
    f.apply(vec![
        set_blocker(blocker_version, "active"),
        json!({"op":"update_node","id":task,"expected_version":version,"patch":{"metadata":{"aq:work_class":"later"}}}),
    ]).await;
    assert!(
        f.store
            .ready_task(&f.p, task)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let version = f.store.get_node(&f.p, blocker).await.unwrap().version;
    f.apply(vec![set_blocker(version, "completed")]).await;
    let after = read(true)
        .await
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let after = node(serde_json::from_slice(&after).unwrap());
    assert_eq!(after["first_ready_at"], observed["first_ready_at"]);
    assert_eq!(after["first_ready_work_class"], "initial");
    assert_eq!(after["metadata"]["aq:work_class"], "later");
}
