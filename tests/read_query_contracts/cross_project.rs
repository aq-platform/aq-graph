use super::*;

struct Project {
    f: Fixture,
    project: Uuid,
    id: Uuid,
}

impl Project {
    async fn new(token: &str, state: &str) -> Self {
        let url = std::env::var("AQ_GRAPH_TEST_DATABASE_URL").unwrap();
        let store = Store::connect(&url, 3).await.unwrap();
        store.migrate().await.unwrap();
        let workspace = Uuid::new_v4();
        store
            .bootstrap(workspace, "cross-test", token)
            .await
            .unwrap();
        let p = store.authenticate(token, workspace).await.unwrap();
        let f = Fixture {
            store,
            p,
            token: token.into(),
            ids: vec![],
        };
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        f.apply(vec![create(project, id, state)]).await;
        Self { f, project, id }
    }
    fn workspace(&self) -> Uuid {
        self.f.p.workspace_id
    }
    fn base(&self) -> String {
        format!(
            "/v1/workspaces/{}/cross-project-dependencies",
            self.workspace()
        )
    }
    fn add(&self, other: &Self, version: i64) -> Value {
        json!({"operation_id":Uuid::new_v4(),"project_id":self.project,"task_id":self.id,
               "expected_version":version,"change":{"action":"add","blocker_project_id":other.project,
               "blocker_workspace_id":other.workspace(),"blocker_id":other.id}})
    }
    fn remove(&self, id: &Value, version: i64) -> Value {
        json!({"operation_id":Uuid::new_v4(),"project_id":self.project,"task_id":self.id,
               "expected_version":version,"change":{"action":"remove","edge_id":id}})
    }
    async fn edit(&self, body: &Value) -> (StatusCode, Value) {
        let req = Request::post(self.base())
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {}", self.f.token))
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = aq_graph::service::router(self.f.store.clone())
            .oneshot(req)
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }
    async fn list(&self, task: bool) -> Value {
        let suffix = if task {
            format!("&task_id={}", self.id)
        } else {
            String::new()
        };
        graph_get(
            &self.f,
            &format!(
                "/cross-project-dependencies?project_id={}{suffix}",
                self.project
            ),
            StatusCode::OK,
        )
        .await
    }
    async fn transition(&self, state: &str, version: i64) {
        self.f.apply(vec![json!({"op":"update_node","id":self.id,"expected_version":version,"patch":{"task_state":state}})]).await;
    }
    async fn ready(&self, expected: bool) {
        let all = graph_get(&self.f, "/ready", StatusCode::OK).await;
        let task = graph_get(&self.f, &format!("/ready/{}", self.id), StatusCode::OK).await;
        for page in [all, task] {
            assert_eq!(
                page["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["id"] == json!(self.id)),
                expected,
                "{page}"
            );
        }
    }
}
fn create(project: Uuid, id: Uuid, state: &str) -> Value {
    json!({"op":"create_node","kind":"task","title":"Private name","id":id,"task_state":state,
        "metadata":{"aq:project_id":project}})
}
#[tokio::test]
async fn cross_project_blocks_page_grant_clock_and_context_until_completion() {
    let token = Uuid::new_v4().to_string();
    let a = Project::new(&token, "active").await;
    let b = Project::new(&token, "draft").await;
    let request = b.add(&a, 1);
    let (status, receipt) = b.edit(&request).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["version"], "2");
    assert_eq!(b.edit(&request).await, (status, receipt.clone()));
    assert_eq!(b.edit(&b.add(&a, 1)).await.0, StatusCode::CONFLICT);
    assert_eq!(b.edit(&b.add(&a, 2)).await.0, StatusCode::CONFLICT);
    assert_eq!(a.edit(&a.add(&b, 1)).await.0, StatusCode::BAD_REQUEST);
    let out = a.list(false).await;
    assert_eq!(out["items"][0]["task_id"], json!(a.id));
    assert_eq!(out["items"][0]["direction"], "outgoing");
    assert_eq!(out["items"][0]["other"]["task_id"], json!(b.id));
    let incoming = b.list(true).await;
    assert_eq!(incoming["items"][0]["edge_id"], receipt["edge_id"]);
    assert_eq!(incoming["items"][0]["other"]["task_id"], json!(a.id));
    assert_eq!(incoming["items"][0]["direction"], "incoming");
    assert_eq!(incoming["items"][0]["satisfied"], false);
    b.transition("active", 2).await;
    let local_path = format!("/nodes/{}/readiness?local_counts=true", b.id);
    let local = graph_get(&b.f, &local_path, StatusCode::OK).await;
    assert_eq!(local["ready"], false);
    assert_eq!(local["total_blockers"], 0);
    b.ready(false).await;
    let clock = || {
        sqlx::query_scalar::<_, bool>(
            "SELECT first_ready_at IS NOT NULL FROM task_first_ready WHERE node_id=$1",
        )
        .bind(b.id)
        .fetch_one(&b.f.store.pool)
    };
    assert!(!clock().await.unwrap());
    let read = graph_get(&b.f, &format!("/nodes/{}/readiness", b.id), StatusCode::OK).await;
    assert_eq!(
        read,
        json!({"ready":false,"total_blockers":1,"satisfied_blockers":0,
        "unsatisfied_blocker_ids":[],"unsatisfied_blockers_truncated":true})
    );
    let context = graph_get(&b.f, &format!("/nodes/{}/context", b.id), StatusCode::OK).await;
    assert_eq!(context["omitted_relationships"]["blocks"], 1);
    assert_eq!(context["truncated"], true);
    assert!(!context.to_string().contains(&a.id.to_string()));
    a.transition("completed", 1).await;
    assert!(clock().await.unwrap());
    let local = graph_get(&b.f, &local_path, StatusCode::OK).await;
    assert_eq!(local["ready"], true);
    assert_eq!(local["total_blockers"], 0);
    b.ready(true).await;
    assert_eq!(b.list(true).await["items"][0]["satisfied"], true);
    let context = graph_get(&b.f, &format!("/nodes/{}/context", b.id), StatusCode::OK).await;
    assert_eq!(context["truncated"], false);
    a.transition("active", 2).await;
    b.ready(false).await;
    let remove = b.remove(&receipt["edge_id"], 3);
    let (status, removed) = b.edit(&remove).await;
    assert_eq!(status, StatusCode::OK, "{removed}");
    assert_eq!(removed["version"], "4");
    assert_eq!(b.edit(&remove).await, (status, removed));
    b.ready(true).await;
    assert_eq!(a.list(true).await["items"], json!([]));
}

#[tokio::test]
async fn denied_or_deleted_blocker_stays_private_and_explicitly_removable() {
    let token = Uuid::new_v4().to_string();
    let a = Project::new(&token, "active").await;
    let mut b = Project::new(&token, "active").await;
    let request = b.add(&a, 1);
    let (status, receipt) = b.edit(&request).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    let mut wrong = b.add(&a, 2);
    wrong["change"]["blocker_project_id"] = json!(Uuid::new_v4());
    assert_eq!(b.edit(&wrong).await.0, StatusCode::NOT_FOUND);
    b.f.token = Uuid::new_v4().to_string();
    b.f.store
        .grant(&b.f.p, "local-only", &b.f.token, Capability::Write)
        .await
        .unwrap();
    assert_eq!(b.edit(&b.add(&a, 2)).await.0, StatusCode::FORBIDDEN);
    let redacted = b.list(true).await;
    assert_eq!(redacted["items"][0]["other"], Value::Null);
    assert!(!redacted.to_string().contains(&a.id.to_string()));
    assert!(!redacted.to_string().contains(&a.project.to_string()));
    a.f.apply(vec![
        json!({"op":"delete_node","id":a.id,"expected_version":1}),
    ])
    .await;
    b.ready(false).await;
    assert_eq!(
        b.edit(&b.remove(&receipt["edge_id"], 2)).await.0,
        StatusCode::OK
    );
    b.ready(true).await;
}

#[tokio::test]
async fn local_edges_cannot_close_a_cycle_through_another_workspace() {
    let token = Uuid::new_v4().to_string();
    let a = Project::new(&token, "active").await;
    let b = Project::new(&token, "active").await;
    let c = Uuid::new_v4();
    a.f.apply(vec![create(a.project, c, "active")]).await;
    assert_eq!(b.edit(&b.add(&a, 1)).await.0, StatusCode::OK);
    let mut link = a.add(&b, 1);
    link["task_id"] = json!(c);
    assert_eq!(a.edit(&link).await.0, StatusCode::OK);
    for kind in ["blocks", "parent-child"] {
        let mutation = json!({"idempotency_key":Uuid::new_v4().to_string(),"operations":[
            {"op":"add_edge","edge_type":kind,"source":c,"target":a.id}]});
        let result =
            a.f.store
                .mutate(&a.f.p, serde_json::from_value(mutation).unwrap())
                .await;
        assert!(matches!(result,Err(Error::Validation(message)) if message.contains("cycle")));
    }
}

#[tokio::test]
async fn concurrent_opposite_cross_dependencies_commit_at_most_one_edge() {
    let token = Uuid::new_v4().to_string();
    let a = Project::new(&token, "active").await;
    let b = Project::new(&token, "active").await;
    let (first, second) = (a.add(&b, 1), b.add(&a, 1));
    let (left, right) = tokio::join!(a.edit(&first), b.edit(&second));
    assert_ne!(
        left.0 == StatusCode::OK,
        right.0 == StatusCode::OK,
        "{left:?} {right:?}"
    );
    assert_eq!(a.list(true).await["items"].as_array().unwrap().len(), 1);
}
