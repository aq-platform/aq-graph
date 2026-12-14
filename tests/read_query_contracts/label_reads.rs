//! Exact label filters and per-label progress across requested workspaces.
use super::*;

struct Scope {
    store: Store,
    app: axum::Router,
    token: String,
}

/// The shared acceptance fixture: `group:alpha` labels six live tasks in the
/// visible workspace, plus two live documents; `group:beta` labels three
/// completed tasks. Deleted, retired, unlabelled and foreign rows surround them.
struct Shared {
    visible: Uuid,
    foreign: Uuid,
    alpha_tasks: Vec<Uuid>,
    alpha_documents: [Uuid; 2],
    retired_document: Uuid,
}

impl Scope {
    async fn new() -> Self {
        let url =
            std::env::var("AQ_GRAPH_TEST_DATABASE_URL").expect("disposable PostgreSQL required");
        let store = Store::connect(&url, 2).await.unwrap();
        store.migrate().await.unwrap();
        Self {
            app: aq_graph::service::router(store.clone()),
            store,
            token: format!("label-reads-{}", Uuid::new_v4()),
        }
    }

    async fn workspace(&self, token: &str, ops: Vec<Value>) -> Uuid {
        let workspace = Uuid::new_v4();
        self.store
            .bootstrap(workspace, "label-reads", token)
            .await
            .unwrap();
        let principal = self.store.authenticate(token, workspace).await.unwrap();
        for chunk in ops.chunks(50) {
            self.store
                .mutate(
                    &principal,
                    serde_json::from_value(
                        json!({"idempotency_key":Uuid::new_v4().to_string(),"operations":chunk}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        workspace
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, Value) {
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.send(
            Request::post(path)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", self.token))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
    }

    async fn progress(&self, body: Value) -> Value {
        let (status, value) = self.post("/v1/label-progress", body).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        value
    }

    async fn task_list(&self, body: Value) -> Value {
        let (status, value) = self.post("/v1/task-list", body).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        value
    }

    async fn nodes(&self, workspace: Uuid, query: &str) -> (StatusCode, Value) {
        self.send(
            Request::get(format!("/v1/workspaces/{workspace}/nodes?{query}"))
                .header("authorization", format!("Bearer {}", self.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    async fn shared(&self) -> Shared {
        let alpha_tasks: Vec<_> = (0..6).map(|_| Uuid::new_v4()).collect();
        let alpha_documents = [Uuid::new_v4(), Uuid::new_v4()];
        let (retired_document, deleted_task, deleted_document) =
            (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let task = |id: &Uuid, title: &str, state: &str, labels: Value, metadata: Value| json!({"op":"create_node","id":id,"kind":"task","title":title,"task_state":state,"labels":labels,"metadata":metadata});
        let mut ops = vec![
            task(
                &alpha_tasks[0],
                "Alpha shipped estimate",
                "completed",
                json!(["group:alpha", "sp:5"]),
                json!({"aq:story_points":9}),
            ),
            task(
                &alpha_tasks[1],
                "Alpha shipped native",
                "completed",
                json!(["group:alpha"]),
                json!({"aq:story_points":3}),
            ),
            task(
                &alpha_tasks[2],
                "Alpha in progress",
                "active",
                json!(["group:alpha"]),
                json!({"aq:story_points":3}),
            ),
            task(
                &alpha_tasks[3],
                "Alpha planned estimate",
                "draft",
                json!(["sp:2", "group:alpha"]),
                json!({}),
            ),
            task(
                &alpha_tasks[4],
                "Alpha planned unestimated",
                "draft",
                json!(["group:alpha"]),
                json!({}),
            ),
            task(
                &alpha_tasks[5],
                "Alpha dropped",
                "canceled",
                json!(["group:alpha"]),
                json!({"aq:story_points":8}),
            ),
            task(
                &deleted_task,
                "Alpha deleted",
                "completed",
                json!(["group:alpha", "sp:40"]),
                json!({}),
            ),
            task(
                &Uuid::new_v4(),
                "Unlabelled task",
                "active",
                json!([]),
                json!({"aq:story_points":5}),
            ),
            task(
                &Uuid::new_v4(),
                "Other label",
                "active",
                json!(["group-alpha", "alpha"]),
                json!({}),
            ),
            json!({"op":"create_node","id":alpha_documents[0],"kind":"knowledge","title":"Alpha brief","labels":["group:alpha"],"content_type":"decision"}),
            json!({"op":"create_node","id":alpha_documents[1],"kind":"knowledge","title":"Alpha notes","labels":["group:alpha"]}),
            json!({"op":"create_node","id":retired_document,"kind":"knowledge","title":"Alpha archive","labels":["group:alpha"]}),
            json!({"op":"create_node","id":deleted_document,"kind":"knowledge","title":"Alpha removed","labels":["group:alpha"]}),
            json!({"op":"create_node","kind":"knowledge","title":"Unlabelled note"}),
        ];
        ops.extend((0..3).map(|i| {
            task(
                &Uuid::new_v4(),
                &format!("Beta shipped {i}"),
                "completed",
                json!(["group:beta"]),
                json!({}),
            )
        }));
        ops.push(json!({"op":"update_node","id":retired_document,"expected_version":1,"patch":{"retired":true,"retirement_reason":"Superseded brief"}}));
        ops.push(json!({"op":"delete_node","id":deleted_task,"expected_version":1}));
        ops.push(json!({"op":"delete_node","id":deleted_document,"expected_version":1}));
        let visible = self.workspace(&self.token, ops).await;
        let foreign_token = format!("label-reads-foreign-{}", Uuid::new_v4());
        let foreign = self
            .workspace(
                &foreign_token,
                vec![
                    task(&Uuid::new_v4(), "Foreign alpha", "active", json!(["group:alpha","sp:13"]), json!({})),
                    json!({"op":"create_node","kind":"knowledge","title":"Foreign alpha note","labels":["group:alpha"]}),
                ],
            )
            .await;
        Shared {
            visible,
            foreign,
            alpha_tasks,
            alpha_documents,
            retired_document,
        }
    }
}

fn ids(items: &Value) -> Vec<Uuid> {
    let mut ids: Vec<Uuid> = items
        .as_array()
        .unwrap()
        .iter()
        .map(|item| serde_json::from_value(item["id"].clone()).unwrap())
        .collect();
    ids.sort_unstable();
    ids
}

fn labels(progress: &Value) -> Vec<&str> {
    progress["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["label"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn label_progress_reports_the_shared_fixture_by_exact_label_and_prefix() {
    let s = Scope::new().await;
    let f = s.shared().await;
    let scope = json!([f.visible, f.foreign]);
    let alpha = s
        .progress(json!({"workspace_ids":scope,"label":"group:alpha","limit":10}))
        .await;
    assert_eq!(alpha["unavailable_workspaces"], json!([f.foreign]));
    assert_eq!(alpha["has_more"], false);
    let doc = |id: Uuid, title: &str, content_type: &str| json!({"id":id,"workspace_id":f.visible,"title":title,"content_type":content_type});
    let expected_alpha = json!({
        "label":"group:alpha",
        "task_counts":{"draft":2,"active":1,"completed":2,"canceled":1},
        "story_points":{"draft":2,"active":3,"completed":8,"canceled":8},
        "unestimated_tasks":1,
        "document_count":2,
        "documents":[doc(f.alpha_documents[0],"Alpha brief","decision"),doc(f.alpha_documents[1],"Alpha notes","note")],
        "documents_truncated":false
    });
    assert_eq!(alpha["groups"], json!([expected_alpha]));
    assert!(!alpha.to_string().contains(&f.retired_document.to_string()));

    let prefix = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","limit":10}))
        .await;
    assert_eq!(labels(&prefix), ["group:alpha", "group:beta"]);
    assert_eq!(prefix["groups"][0], expected_alpha);
    assert_eq!(
        prefix["groups"][1],
        json!({"label":"group:beta","task_counts":{"draft":0,"active":0,"completed":3,"canceled":0},
               "story_points":{"draft":0,"active":0,"completed":0,"canceled":0},
               "unestimated_tasks":3,"document_count":0,"documents":[],"documents_truncated":false})
    );
    let open = s
        .progress(
            json!({"workspace_ids":scope,"label_prefix":"group:","open_only":true,"limit":10}),
        )
        .await;
    assert_eq!(labels(&open), ["group:alpha"]);
    assert_eq!(open["has_more"], false);
    let first = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","limit":1}))
        .await;
    assert_eq!(labels(&first), ["group:alpha"]);
    assert_eq!(first["has_more"], true);
    let open_beta = s
        .progress(
            json!({"workspace_ids":[f.visible],"label":"group:beta","open_only":true,"limit":1}),
        )
        .await;
    assert_eq!(open_beta["groups"], json!([]));
    assert_eq!(open_beta["has_more"], false);
    let none = s
        .progress(json!({"workspace_ids":scope,"label":"group:none","limit":5}))
        .await;
    assert_eq!(
        none,
        json!({"groups":[],"unavailable_workspaces":[f.foreign],"has_more":false})
    );
    let (status, _) = s
        .post(
            "/v1/label-progress",
            json!({"workspace_ids":[f.foreign],"label":"group:alpha","limit":5}),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // The same membership filters the task list and the workspace record list.
    let listed = s
        .task_list(json!({"workspace_ids":scope,"label":"group:alpha","limit":64}))
        .await;
    assert_eq!(ids(&listed["items"]), {
        let mut expected = f.alpha_tasks.clone();
        expected.sort_unstable();
        expected
    });
    let completed = s
        .task_list(json!({"workspace_ids":scope,"label":"group:alpha","state":"completed","q":"native","limit":64}))
        .await;
    assert_eq!(ids(&completed["items"]), [f.alpha_tasks[1]]);
    let page = s
        .task_list(json!({"workspace_ids":scope,"label":"group:alpha","limit":4}))
        .await;
    assert_eq!(page["has_more"], true);
    let last = &page["items"][3];
    let rest = s
        .task_list(json!({"workspace_ids":scope,"label":"group:alpha","limit":4,"before":[last["updated_at"],last["id"]]}))
        .await;
    assert_eq!(rest["has_more"], false);
    assert_eq!(
        page["items"].as_array().unwrap().len() + rest["items"].as_array().unwrap().len(),
        6
    );
    let unlabelled = s
        .task_list(json!({"workspace_ids":scope,"label":"group:none","limit":64}))
        .await;
    assert_eq!(unlabelled["items"], json!([]));

    let (status, all) = s.nodes(f.visible, "label=group%3Aalpha&limit=200").await;
    assert_eq!(status, StatusCode::OK, "{all}");
    let mut live: Vec<_> = f
        .alpha_tasks
        .iter()
        .chain(&f.alpha_documents)
        .copied()
        .collect();
    live.sort_unstable();
    assert_eq!(ids(&all["items"]), live);
    let (_, retired) = s
        .nodes(
            f.visible,
            "label=group%3Aalpha&kind=knowledge&include_retired=true",
        )
        .await;
    let mut documents = vec![
        f.alpha_documents[0],
        f.alpha_documents[1],
        f.retired_document,
    ];
    documents.sort_unstable();
    assert_eq!(ids(&retired["items"]), documents);
    let mut paged = Vec::new();
    let mut cursor = String::new();
    loop {
        let (_, page) = s
            .nodes(
                f.visible,
                &format!("label=group%3Aalpha&kind=task&limit=4{cursor}"),
            )
            .await;
        paged.extend(ids(&page["items"]));
        match page["next_cursor"].as_str() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    paged.sort_unstable();
    assert_eq!(paged.len(), 6);
    assert!(paged.iter().all(|id| f.alpha_tasks.contains(id)));
}

#[tokio::test]
async fn label_progress_groups_documents_and_prefixes_without_task_join_effects() {
    let s = Scope::new().await;
    let task = |title: &str, state: &str, labels: Value| json!({"op":"create_node","kind":"task","title":title,"task_state":state,"labels":labels});
    let mut ops = vec![
        task("Canceled only", "canceled", json!(["group:gamma"])),
        task("Longer label", "completed", json!(["group:gammaray"])),
        task("Open epsilon", "active", json!(["group:epsilon"])),
        task("Second open epsilon", "draft", json!(["group:epsilon"])),
        task("Upper case", "completed", json!(["group:Zeta"])),
        task(
            "Literal percent",
            "active",
            json!(["pct%x", "pct_x", "pctXx"]),
        ),
        task("Literal escape", "active", json!(["esc\\x", "escx"])),
        json!({"op":"create_node","kind":"knowledge","title":"Delta only","labels":["group:delta"]}),
    ];
    // 21 documents for one group; titles collide so ordering falls back to ID.
    ops.extend((0..21).map(|i| {
        json!({"op":"create_node","kind":"knowledge","title":format!("Epsilon doc {:02}", i / 2),"labels":["group:epsilon"]})
    }));
    let workspace = s.workspace(&s.token, ops).await;
    let scope = json!([workspace]);
    let all = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","limit":100}))
        .await;
    assert_eq!(
        labels(&all),
        [
            "group:Zeta",
            "group:delta",
            "group:epsilon",
            "group:gamma",
            "group:gammaray"
        ]
    );
    let delta = &all["groups"][1];
    assert_eq!(delta["document_count"], 1);
    assert_eq!(
        delta["task_counts"],
        json!({"draft":0,"active":0,"completed":0,"canceled":0})
    );
    let epsilon = &all["groups"][2];
    assert_eq!(
        epsilon["task_counts"],
        json!({"draft":1,"active":1,"completed":0,"canceled":0})
    );
    assert_eq!(epsilon["unestimated_tasks"], 2);
    assert_eq!(epsilon["document_count"], 21);
    assert_eq!(epsilon["documents_truncated"], true);
    let documents = epsilon["documents"].as_array().unwrap();
    assert_eq!(documents.len(), 20);
    let order: Vec<(String, String)> = documents
        .iter()
        .map(|d| {
            (
                d["title"].as_str().unwrap().to_owned(),
                d["id"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let mut sorted = order.clone();
    sorted.sort();
    assert_eq!(order, sorted, "documents are ordered by title, then ID");
    assert!(
        documents
            .iter()
            .all(|d| d["workspace_id"] == json!(workspace))
    );
    let again = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","limit":100}))
        .await;
    assert_eq!(again, all, "ordering is stable");
    assert_eq!(
        all["groups"][3]["task_counts"],
        json!({"draft":0,"active":0,"completed":0,"canceled":1})
    );
    let open = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","open_only":true,"limit":1}))
        .await;
    assert_eq!(labels(&open), ["group:epsilon"]);
    assert_eq!(open["has_more"], false, "the limit applies after open_only");
    let paged = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:","limit":2}))
        .await;
    assert_eq!(labels(&paged), ["group:Zeta", "group:delta"]);
    assert_eq!(paged["has_more"], true);

    for (prefix, expected) in [
        ("pct%", vec!["pct%x"]),
        ("pct_", vec!["pct_x"]),
        ("pct", vec!["pct%x", "pctXx", "pct_x"]),
        ("esc\\", vec!["esc\\x"]),
        ("%", vec![]),
        ("_", vec![]),
    ] {
        let found = s
            .progress(json!({"workspace_ids":scope,"label_prefix":prefix,"limit":10}))
            .await;
        assert_eq!(labels(&found), expected, "prefix {prefix}");
    }
    let exact = s
        .progress(json!({"workspace_ids":scope,"label":"pct%","limit":10}))
        .await;
    assert_eq!(exact["groups"], json!([]));
    let gamma = s
        .progress(json!({"workspace_ids":scope,"label":"group:gamma","limit":10}))
        .await;
    assert_eq!(labels(&gamma), ["group:gamma"]);
    let gammas = s
        .progress(json!({"workspace_ids":scope,"label_prefix":"group:gamma","limit":10}))
        .await;
    assert_eq!(labels(&gammas), ["group:gamma", "group:gammaray"]);
}

#[tokio::test]
async fn story_points_follow_label_then_native_precedence() {
    let s = Scope::new().await;
    let cases = [
        (json!(["sp:0"]), json!(4)),
        (json!(["sp:1001"]), json!(6)),
        (json!(["sp:2", "sp:3"]), json!(7)),
        (json!(["sp:3", "sp:3"]), json!(null)),
        (json!(["sp:1000"]), json!(null)),
        (json!(["sp:99999999999999999999"]), json!(2)),
        (json!(["sp:1001"]), json!(null)),
        (json!([]), json!(1001)),
        (json!([]), json!("5")),
        (json!([]), json!(2.5)),
        (json!([]), json!(0)),
        (json!(["sp:007"]), json!(null)),
        (json!(["SP:4"]), json!(null)),
    ];
    let ops = cases
        .iter()
        .map(|(extra, native)| {
            let mut labels = vec![json!("group:alpha")];
            labels.extend(extra.as_array().unwrap().iter().cloned());
            let metadata = if native.is_null() {
                json!({})
            } else {
                json!({"aq:story_points":native})
            };
            json!({"op":"create_node","kind":"task","title":"Estimate case","task_state":"active","labels":labels,"metadata":metadata})
        })
        .collect();
    let workspace = s.workspace(&s.token, ops).await;
    let progress = s
        .progress(json!({"workspace_ids":[workspace],"label":"group:alpha","limit":1}))
        .await;
    let group = &progress["groups"][0];
    assert_eq!(group["task_counts"]["active"], 13);
    // 4 + 6 + 7 + 3 + 1000 + 2; the remaining seven cases are unestimated.
    assert_eq!(group["story_points"]["active"], 1022);
    assert_eq!(group["unestimated_tasks"], 7);
}

#[tokio::test]
async fn label_reads_validate_selectors_and_advertise_capabilities() {
    let s = Scope::new().await;
    let workspace = s
        .workspace(
            &s.token,
            vec![json!({"op":"create_node","kind":"task","title":"Long label","task_state":"active","labels":["é".repeat(64)]})],
        )
        .await;
    let long = "x".repeat(129);
    let multibyte = format!("{}a", "é".repeat(64));
    for label in [
        "",
        long.as_str(),
        multibyte.as_str(),
        "group:\u{7}",
        "group:\nalpha",
        "\u{80}",
    ] {
        for (path, body) in [
            (
                "/v1/task-list",
                json!({"workspace_ids":[workspace],"label":label,"limit":5}),
            ),
            (
                "/v1/label-progress",
                json!({"workspace_ids":[workspace],"label":label,"limit":5}),
            ),
            (
                "/v1/label-progress",
                json!({"workspace_ids":[workspace],"label_prefix":label,"limit":5}),
            ),
        ] {
            let (status, value) = s.post(path, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {label:?} {value}");
            assert_eq!(value["error"]["code"], "validation");
        }
    }
    for query in ["label=", &format!("label={long}"), "label=group%3A%07"] {
        let (status, value) = s.nodes(workspace, query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query} {value}");
    }
    for body in [
        json!({"workspace_ids":[workspace],"limit":5}),
        json!({"workspace_ids":[workspace],"label":"a","label_prefix":"a","limit":5}),
        json!({"workspace_ids":[workspace],"label":"a","limit":0}),
        json!({"workspace_ids":[workspace],"label":"a","limit":101}),
        json!({"workspace_ids":[],"label":"a","limit":5}),
        json!({"workspace_ids":[workspace],"label":"a","limit":5,"label_pattern":"a"}),
    ] {
        let (status, value) = s.post("/v1/label-progress", body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body} {value}");
    }
    let longest = "é".repeat(64);
    let listed = s
        .task_list(json!({"workspace_ids":[workspace],"label":longest,"limit":5}))
        .await;
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    let progress = s
        .progress(json!({"workspace_ids":[workspace],"label_prefix":"é","limit":5}))
        .await;
    assert_eq!(labels(&progress), [longest.as_str()]);

    let (status, capabilities) = s
        .send(
            Request::get("/v1/capabilities")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        capabilities,
        json!({"api_version":"1","capabilities":["cross-project-dependencies","label-progress","nodes.label","task-list.label"]})
    );
}

#[tokio::test]
async fn plain_task_search_includes_label_and_text_matches_before_paging() {
    let s = Scope::new().await;
    let base = Uuid::new_v4().as_u128() & !65535;
    let id = |i| Uuid::from_u128(base + i);
    let mut ops: Vec<Value> = (0..265).map(|i| json!({"op":"create_node","id":id(i),"kind":"task","title":format!("Task {i}"),"task_state":"active","labels":["JIRA-5120"]})).collect();
    // Search must find a label both in the bounded prefix and beyond it.
    ops[1]["labels"] = json!(["JIRA-512"]);
    ops[260]["labels"] = json!(["JIRA-512"]);
    ops[261]["title"] = json!("Fix JIRA-512");
    ops[262]["body"] = json!("See JIRA-512");
    ops[263]["title"] = json!("JIRA-512");
    ops[263]["labels"] = json!(["JIRA-512"]);
    ops.push(json!({"op":"create_node","id":id(265),"kind":"knowledge","title":"Unrelated","labels":["JIRA-512"]}));
    let workspace = {
        let _guard = BULK_WRITES.lock().await;
        s.workspace(&s.token, ops).await
    };
    let mut cursor = String::new();
    let mut seen = Vec::new();
    loop {
        let (status, value) = s
            .send(
                Request::get(format!(
                    "/v1/workspaces/{workspace}/search?kind=task&q=JIRA-512&limit=2{cursor}"
                ))
                .header("authorization", format!("Bearer {}", s.token))
                .body(Body::empty())
                .unwrap(),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{value}");
        seen.extend(
            value["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].clone()),
        );
        let Some(next) = value["next_cursor"].as_str() else {
            break;
        };
        assert!(seen.len() <= 5);
        cursor = format!("&cursor={next}");
    }
    assert_eq!(seen, [1, 260, 261, 262, 263].map(|i| json!(id(i))));
    let mut query = json!({"workspace_ids":[workspace],"q":"JIRA-512","limit":8,"state":"active"});
    let rows = s.task_list(query.clone()).await;
    let items = rows["items"].as_array().unwrap();
    assert_eq!(items.len(), seen.len());
    assert!(
        seen.iter()
            .all(|id| items.iter().any(|row| row["id"] == *id))
    );
    query["label"] = json!("JIRA-512");
    let filtered = s.task_list(query).await;
    assert_eq!(filtered["items"].as_array().unwrap().len(), 3);
}
