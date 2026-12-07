//! Per-label task progress and labelled knowledge across requested workspaces.
use super::*;
use serde::Deserialize;

/// Documents returned per group; `document_count` stays exact.
const DOCUMENTS_PER_GROUP: i64 = 20;
const MAX_GROUPS: u16 = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LabelProgressQuery {
    workspace_ids: Vec<Uuid>,
    label: Option<String>,
    label_prefix: Option<String>,
    #[serde(default)]
    open_only: bool,
    limit: u16,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct LabelProgress {
    groups: Vec<LabelGroup>,
    unavailable_workspaces: Vec<Uuid>,
    has_more: bool,
}

#[derive(Deserialize, Serialize)]
struct LabelGroup {
    label: String,
    task_counts: StateTotals,
    story_points: StateTotals,
    unestimated_tasks: i64,
    document_count: i64,
    documents: Vec<LabelDocument>,
    documents_truncated: bool,
}

#[derive(Deserialize, Serialize)]
struct StateTotals {
    draft: i64,
    active: i64,
    completed: i64,
    canceled: i64,
}

#[derive(Deserialize, Serialize)]
struct LabelDocument {
    id: Uuid,
    workspace_id: Uuid,
    title: String,
    content_type: KnowledgeType,
}

/// Exact membership is answered by the labels index; the group is the label itself.
const EXACT_MATCH: (&str, &str) = (
    "n.labels @> jsonb_build_array($3::text)",
    "SELECT $3::text AS label",
);
/// A prefix is compared literally (`starts_with`), so `%`, `_` and `\` have no
/// pattern meaning. Each distinct matching label of a record forms its own group.
const PREFIX_MATCH: (&str, &str) = (
    "true",
    "SELECT DISTINCT e AS label FROM jsonb_array_elements_text(n.labels) e WHERE starts_with(e, $3::text)",
);

/// Story points follow the AQ estimate precedence: exactly one distinct
/// `sp:N` label with 1 <= N <= 1000 wins; otherwise a native integer
/// `aq:story_points` in that range; otherwise the task is unestimated.
const PROGRESS_SQL: &str = r#"WITH requested AS (SELECT unnest($1::uuid[]) AS workspace_id),
      access AS MATERIALIZED (
          SELECT r.workspace_id, c.workspace_id IS NOT NULL AS allowed
          FROM requested r LEFT JOIN credentials c
            ON c.workspace_id=r.workspace_id AND c.token_hash=$2
      ), matches AS MATERIALIZED (
          SELECT m.label, n.id, n.workspace_id, n.kind, n.task_state, n.retired,
                 CASE WHEN n.kind='knowledge' THEN n.title END AS title, n.content_type,
                 COALESCE(sp.points,
                     CASE WHEN jsonb_typeof(n.metadata->'aq:story_points')='number'
                           AND (n.metadata->>'aq:story_points') ~ '^[1-9][0-9]*$'
                           AND (n.metadata->>'aq:story_points')::numeric <= 1000
                          THEN (n.metadata->>'aq:story_points')::integer END) AS points
          FROM (SELECT workspace_id FROM access WHERE allowed) a
          JOIN nodes n ON n.workspace_id=a.workspace_id AND NOT n.deleted
          CROSS JOIN LATERAL ({group}) m
          CROSS JOIN LATERAL (
              SELECT CASE WHEN count(DISTINCT e)=1 AND substr(min(e),4)::numeric <= 1000
                          THEN substr(min(e),4)::integer END AS points
              FROM jsonb_array_elements_text(n.labels) e
              WHERE n.kind='task' AND e ~ '^sp:[1-9][0-9]*$'
          ) sp
          WHERE {filter}
      ), tasks AS (
          SELECT label, task_state, points FROM matches WHERE kind='task'
      ), task_groups AS (
          SELECT label,
                 count(*) FILTER (WHERE task_state='draft') AS draft,
                 count(*) FILTER (WHERE task_state='active') AS active,
                 count(*) FILTER (WHERE task_state='completed') AS completed,
                 count(*) FILTER (WHERE task_state='canceled') AS canceled,
                 COALESCE(sum(points) FILTER (WHERE task_state='draft'),0) AS draft_points,
                 COALESCE(sum(points) FILTER (WHERE task_state='active'),0) AS active_points,
                 COALESCE(sum(points) FILTER (WHERE task_state='completed'),0) AS completed_points,
                 COALESCE(sum(points) FILTER (WHERE task_state='canceled'),0) AS canceled_points,
                 count(*) FILTER (WHERE points IS NULL) AS unestimated
          FROM tasks GROUP BY label
      ), documents AS (
          SELECT label, id, workspace_id, title, content_type,
                 row_number() OVER (PARTITION BY label ORDER BY title COLLATE "C", id) AS rank,
                 count(*) OVER (PARTITION BY label) AS total
          FROM matches WHERE kind='knowledge' AND NOT retired
      ), document_items AS (
          SELECT label, jsonb_agg(jsonb_build_object('id',id,'workspace_id',workspace_id,
                 'title',title,'content_type',content_type) ORDER BY rank) AS items
          FROM documents WHERE rank <= $6 GROUP BY label
      ), selected AS MATERIALIZED (
          SELECT label, t.draft, t.active, t.completed, t.canceled, t.draft_points,
                 t.active_points, t.completed_points, t.canceled_points, t.unestimated,
                 d.total AS document_count
          FROM task_groups t
          FULL JOIN (SELECT label, total FROM documents WHERE rank=1) d USING (label)
          WHERE NOT $4 OR COALESCE(t.draft,0) + COALESCE(t.active,0) > 0
          ORDER BY label COLLATE "C" LIMIT $5
      )
 SELECT jsonb_build_object(
     'groups', COALESCE((SELECT jsonb_agg(jsonb_build_object(
         'label', s.label,
         'task_counts', jsonb_build_object('draft',COALESCE(s.draft,0),'active',COALESCE(s.active,0),
             'completed',COALESCE(s.completed,0),'canceled',COALESCE(s.canceled,0)),
         'story_points', jsonb_build_object('draft',COALESCE(s.draft_points,0),'active',COALESCE(s.active_points,0),
             'completed',COALESCE(s.completed_points,0),'canceled',COALESCE(s.canceled_points,0)),
         'unestimated_tasks', COALESCE(s.unestimated,0),
         'document_count', COALESCE(s.document_count,0),
         'documents', COALESCE(i.items,'[]'),
         'documents_truncated', COALESCE(s.document_count,0) > $6
     ) ORDER BY s.label COLLATE "C")
     FROM selected s LEFT JOIN document_items i ON i.label=s.label),'[]'),
     'unavailable_workspaces', ARRAY(SELECT workspace_id FROM access WHERE NOT allowed ORDER BY workspace_id),
     'has_more', false
 )"#;

impl Store {
    pub(crate) async fn label_progress(
        &self,
        token: &str,
        mut query: LabelProgressQuery,
    ) -> Result<LabelProgress> {
        query.validate()?;
        query.workspace_ids.sort_unstable();
        query.workspace_ids.dedup();
        let (selector, (filter, group)) = match (query.label, query.label_prefix) {
            (Some(label), None) => (label, EXACT_MATCH),
            (None, Some(prefix)) => (prefix, PREFIX_MATCH),
            _ => return Err(Error::Internal("validated selector".into())),
        };
        let sql = PROGRESS_SQL
            .replace("{group}", group)
            .replace("{filter}", filter);
        // Authorization, task counts and documents share one statement snapshot.
        let raw = sqlx::query_scalar::<_, Value>(&sql)
            .bind(&query.workspace_ids)
            .bind(hash(token.as_bytes()))
            .bind(selector)
            .bind(query.open_only)
            .bind(i64::from(query.limit) + 1)
            .bind(DOCUMENTS_PER_GROUP)
            .persistent(false)
            .fetch_one(&self.pool)
            .await?;
        let mut progress: LabelProgress = decode(raw)?;
        if progress.unavailable_workspaces.len() == query.workspace_ids.len() {
            return Err(Error::Unauthorized);
        }
        progress.has_more = progress.groups.len() > usize::from(query.limit);
        progress.groups.truncate(usize::from(query.limit));
        Ok(progress)
    }
}

impl LabelProgressQuery {
    fn validate(&self) -> Result<()> {
        let invalid = || Error::Validation("Invalid label progress parameters".into());
        if !(1..=4096).contains(&self.workspace_ids.len())
            || self.workspace_ids.iter().any(Uuid::is_nil)
            || !(1..=MAX_GROUPS).contains(&self.limit)
        {
            return Err(invalid());
        }
        match (&self.label, &self.label_prefix) {
            (Some(selector), None) | (None, Some(selector)) => validate_label_selector(selector),
            _ => Err(Error::Validation(
                "exactly one of label or label_prefix is required".into(),
            )),
        }
    }
}
