use super::*;
use crate::store::{LabelProgress, LabelProgressQuery, TaskList, TaskListQuery};
use axum::http::HeaderMap;

/// Optional read features this build serves. A client probes this before
/// relying on one: a Graph without the route answers 404, and older builds
/// also refuse unknown request fields such as `label` with 400.
const CAPABILITIES: [&str; 4] = [
    "cross-project-dependencies",
    "label-progress",
    "nodes.label",
    "task-list.label",
];

pub(super) async fn capabilities() -> Json<Value> {
    Json(json!({"api_version":"1","capabilities":CAPABILITIES}))
}

pub(super) async fn read(
    State(state): State<HttpState>,
    headers: HeaderMap,
    input: std::result::Result<Json<TaskListQuery>, JsonRejection>,
) -> Result<Json<TaskList>> {
    let token = bearer(&headers).ok_or(Error::Unauthorized)?;
    Ok(Json(
        state.store.task_list(token, parse_json(input)?).await?,
    ))
}

pub(super) async fn label_progress(
    State(state): State<HttpState>,
    headers: HeaderMap,
    input: std::result::Result<Json<LabelProgressQuery>, JsonRejection>,
) -> Result<Json<LabelProgress>> {
    let token = bearer(&headers).ok_or(Error::Unauthorized)?;
    Ok(Json(
        state
            .store
            .label_progress(token, parse_json(input)?)
            .await?,
    ))
}
