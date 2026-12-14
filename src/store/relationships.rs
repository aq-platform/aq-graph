//! Complete relationship reads independent of the bounded Context projection.
use super::*;

impl Store {
    pub async fn relationships(
        &self,
        p: &Principal,
        id: Uuid,
        q: RelationshipQuery,
    ) -> Result<RelationshipPage> {
        let page = ListQuery {
            limit: q.limit,
            cursor: q.cursor,
        };
        page.validate()?;
        let after = cursor(&page)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        if load_node(&mut tx, p.workspace_id, id).await?.deleted {
            return Err(Error::NotFound);
        }
        // One snapshot for the total and the page, including an empty final page.
        let bundle: Value = sqlx::query_scalar(
            "WITH matching AS MATERIALIZED (
                SELECT e.* FROM edges e WHERE workspace_id=$1 AND NOT deleted
                AND ($3::text IS NULL OR edge_type=$3)
                AND (($4 IN ('both','outgoing') AND source=$2)
                  OR ($4 IN ('both','incoming') AND target=$2))
             ), page AS (
                SELECT * FROM matching WHERE ($5::uuid IS NULL OR id>$5)
                ORDER BY id LIMIT $6
             ) SELECT jsonb_build_object(
                'total',(SELECT count(*) FROM matching),
                'items',COALESCE((SELECT jsonb_agg(to_jsonb(page) ORDER BY id) FROM page),'[]'::jsonb))",
        )
        .bind(p.workspace_id)
        .bind(id)
        .bind(q.edge_type.map(EdgeType::as_str))
        .bind(q.direction.as_str())
        .bind(after)
        .bind(i64::from(q.limit) + 1)
        .fetch_one(&mut *tx)
        .await?;
        let mut items: Vec<Edge> = decode(bundle["items"].clone())?;
        let more = items.len() > q.limit as usize;
        items.truncate(q.limit as usize);
        let next_cursor = more.then(|| items.last().unwrap().id.to_string());
        tx.commit().await?;
        Ok(RelationshipPage {
            items,
            next_cursor,
            total: decode(bundle["total"].clone())?,
        })
    }

    pub async fn readiness(
        &self,
        p: &Principal,
        id: Uuid,
        q: ReadinessQuery,
    ) -> Result<ReadinessSummary> {
        self.readiness_counts(p, id, q, false).await
    }

    /// Repository ancestry compares the local relationship pages to a
    /// local count. This selector never relaxes global readiness.
    pub(crate) async fn readiness_counts(
        &self,
        p: &Principal,
        id: Uuid,
        q: ReadinessQuery,
        local_counts: bool,
    ) -> Result<ReadinessSummary> {
        ListQuery {
            limit: q.limit,
            cursor: None,
        }
        .validate()?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let node = load_node(&mut tx, p.workspace_id, id).await?;
        if node.deleted {
            return Err(Error::NotFound);
        }
        if node.kind != NodeKind::Task {
            return Err(Error::Validation("readiness requires a task".into()));
        }
        let counts: Value = sqlx::query_scalar(
            "WITH blockers AS MATERIALIZED (
                SELECT n.id, (NOT n.deleted AND n.task_state='completed') AS satisfied
                FROM edges e JOIN nodes n ON n.workspace_id=e.workspace_id AND n.id=e.source
                WHERE e.workspace_id=$1 AND e.target=$2 AND e.edge_type='blocks' AND NOT e.deleted
                UNION ALL
                -- Aggregate remote blockers without disclosing identifiers to
                -- workspace-only callers. Authorized cross-project reads name them.
                SELECT NULL::uuid, satisfied FROM active_cross_dependencies
                WHERE NOT $4 AND target_workspace=$1 AND target=$2
             ) SELECT jsonb_build_object('total',count(*),
                'satisfied',count(*) FILTER (WHERE satisfied),
                'ids',(SELECT COALESCE(jsonb_agg(id ORDER BY id),'[]'::jsonb)
                       FROM (SELECT id FROM blockers WHERE NOT satisfied AND id IS NOT NULL ORDER BY id LIMIT $3) bounded))
             FROM blockers",
        )
        .bind(p.workspace_id)
        .bind(id)
        .bind(i64::from(q.limit))
        .bind(local_counts)
        .fetch_one(&mut *tx)
        .await?;
        // Reuse the intrinsic readiness predicate, including lifecycle, leaf and ancestor guards.
        let ready = sqlx::query_scalar::<_, Value>(READY_PAGE_SQL)
            .bind(p.workspace_id)
            .bind(id)
            .bind(id)
            .bind(None::<Uuid>)
            .bind(1_i64)
            .bind(false)
            .fetch_optional(&mut *tx)
            .await?
            .is_some();
        let total_blockers: i64 = decode(counts["total"].clone())?;
        let satisfied_blockers: i64 = decode(counts["satisfied"].clone())?;
        let unsatisfied_blocker_ids: Vec<Uuid> = decode(counts["ids"].clone())?;
        let unsatisfied_blockers_truncated =
            total_blockers - satisfied_blockers > unsatisfied_blocker_ids.len() as i64;
        tx.commit().await?;
        Ok(ReadinessSummary {
            ready,
            total_blockers,
            satisfied_blockers,
            unsatisfied_blocker_ids,
            unsatisfied_blockers_truncated,
        })
    }
}
