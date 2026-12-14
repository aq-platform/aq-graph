//! Cross-project constraints are separate from the workspace-local graph.
//! Readers see foreign details only with authority in both workspaces.
use super::*;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CrossQuery {
    project_id: Uuid,
    task_id: Option<Uuid>,
    cursor: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CrossEdit {
    operation_id: Uuid,
    project_id: Uuid,
    task_id: Uuid,
    expected_version: i64,
    change: Change,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Add {
        blocker_workspace_id: Uuid,
        blocker_project_id: Uuid,
        blocker_id: Uuid,
    },
    Remove {
        edge_id: Uuid,
    },
}

fn task_in(node: &Node, project: Uuid) -> Result<()> {
    if node.deleted
        || node.kind != NodeKind::Task
        || node.metadata["aq:project_id"] != json!(project)
    {
        return Err(Error::NotFound);
    }
    Ok(())
}

fn may_add(task: &Node) -> bool {
    !task.retired && matches!(task.task_state, Some(TaskState::Active | TaskState::Draft))
}

async fn check_grant(
    tx: &mut Tx<'_>,
    token_hash: &str,
    workspace: Uuid,
    write: bool,
) -> Result<()> {
    let allowed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM credentials WHERE workspace_id=$1 AND token_hash=$2
             AND (NOT $3 OR capability IN ('write','admin')))",
    )
    .bind(workspace)
    .bind(token_hash)
    .bind(write)
    .fetch_one(&mut **tx)
    .await?;
    allowed.then_some(()).ok_or(Error::Forbidden)
}

impl Store {
    pub(crate) async fn cross_dependencies(
        &self,
        p: &Principal,
        token: &str,
        q: CrossQuery,
    ) -> Result<Value> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let digest = hash(token.as_bytes());
        check_grant(&mut tx, &digest, p.workspace_id, false).await?;
        let mut reply = if let Some(id) = q.task_id {
            let node = load_node(&mut tx, p.workspace_id, id).await?;
            task_in(&node, q.project_id)?;
            json!({"task_id":id,"version":node.version.to_string(),"can_add":may_add(&node)})
        } else {
            json!({"project_id":q.project_id})
        };
        let mut items = sqlx::query_scalar::<_, Value>(
            "WITH related AS (
                SELECT id,satisfied,'incoming' AS direction,target AS local_id,source AS other_id,
                    source_project AS other_project,source_workspace AS other_workspace
                FROM active_cross_dependencies WHERE target_workspace=$1 AND target_project=$2
                UNION ALL
                SELECT id,satisfied,'outgoing',source,target,target_project,target_workspace
                FROM active_cross_dependencies WHERE source_workspace=$1 AND source_project=$2
            ) SELECT jsonb_build_object('edge_id',r.id,'task_id',r.local_id,'direction',r.direction,
                    'satisfied',r.satisfied,'other',
                    CASE WHEN c.workspace_id IS NOT NULL AND NOT n.deleted
                          AND n.metadata->>'aq:project_id'=r.other_project::text THEN
                    jsonb_build_object('task_id',n.id,'title',n.title,'task_state',n.task_state,
                        'project_id',r.other_project,'workspace_id',n.workspace_id) END)
              FROM related r JOIN nodes l ON l.id=r.local_id
              JOIN nodes n ON n.id=r.other_id
              LEFT JOIN credentials c ON c.workspace_id=r.other_workspace AND c.token_hash=$5
              WHERE NOT l.deleted AND l.metadata->>'aq:project_id'=$2::uuid::text
                AND ($3::uuid IS NULL OR r.local_id=$3)
                AND ($4::uuid IS NULL OR r.id>$4)
              ORDER BY r.id LIMIT 65",
        )
        .bind(p.workspace_id)
        .bind(q.project_id)
        .bind(q.task_id)
        .bind(q.cursor)
        .bind(digest)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        reply["next_cursor"] = if items.len() > 64 {
            items.truncate(64);
            items[63]["edge_id"].clone()
        } else {
            Value::Null
        };
        if q.task_id.is_some() {
            for item in &mut items {
                if let Some(object) = item.as_object_mut() {
                    object.remove("task_id");
                }
            }
        }
        reply["items"] = Value::Array(items);
        check_response(&reply)?;
        Ok(reply)
    }

    pub(crate) async fn edit_cross_dependency(
        &self,
        p: &Principal,
        token: &str,
        edit: CrossEdit,
    ) -> Result<Value> {
        p.require_write()?;
        if edit.operation_id.is_nil()
            || edit.task_id.is_nil()
            || edit.project_id.is_nil()
            || edit.expected_version <= 0
        {
            return Err(Error::Validation("invalid dependency request".into()));
        }
        let payload = hash(&serde_json::to_vec(&edit).map_err(|e| Error::Internal(e.to_string()))?);
        let digest = hash(token.as_bytes());
        retry_write(|| self.edit_cross_once(p, &digest, &edit, &payload)).await
    }

    async fn edit_cross_once(
        &self,
        p: &Principal,
        digest: &str,
        edit: &CrossEdit,
        payload: &str,
    ) -> Result<Value> {
        let mut tx = self.write_tx().await?;
        check_grant(&mut tx, digest, p.workspace_id, true).await?;
        if let Change::Add {
            blocker_workspace_id,
            ..
        } = edit.change
        {
            check_grant(&mut tx, digest, blocker_workspace_id, true).await?;
        }
        let key = edit.operation_id.to_string();
        let receipt = Receipt {
            principal: p,
            operation: "cross_dependency",
            key: &key,
            payload,
        };
        if let Some(value) = receipt.load_or_reserve(&mut tx).await? {
            return Ok(value);
        }
        let target = load_node_write(&mut tx, p.workspace_id, edit.task_id).await?;
        task_in(&target, edit.project_id)?;
        expected(target.version, edit.expected_version)?;
        let (edge, operation) = edit.apply(&mut tx, p, &target).await?;
        // Invalidate prior scheduling observations and record the reason without
        // copying any other workspace's identifiers into task history.
        let journal = Journal {
            principal: p,
            change: Uuid::new_v4(),
            reason: Some(operation),
        };
        journal
            .insert(
                &mut tx,
                ChangeSet {
                    name: None,
                    operations: &[],
                    status: "applied",
                },
            )
            .await?;
        journal
            .checkpoint(&mut tx, vec![target.id], "links_changed")
            .await?;
        let result = json!({"edge_id":edge,"version":(target.version+1).to_string()});
        save_result(
            &mut tx,
            journal.change,
            &MutationResult {
                change_set_id: journal.change,
                results: vec![result.clone()],
            },
        )
        .await?;
        receipt.save(&mut tx, result.clone()).await?;
        tx.commit().await?;
        Ok(result)
    }
}

impl CrossEdit {
    async fn apply(
        &self,
        tx: &mut Tx<'_>,
        p: &Principal,
        target: &Node,
    ) -> Result<(Uuid, &'static str)> {
        match self.change {
            Change::Add {
                blocker_workspace_id,
                blocker_project_id,
                blocker_id,
            } => {
                if self.project_id == blocker_project_id
                    || blocker_project_id.is_nil()
                    || !may_add(target)
                {
                    return Err(Error::Conflict(
                        "dependency needs an open task and another project".into(),
                    ));
                }
                let source = load_node(tx, blocker_workspace_id, blocker_id).await?;
                task_in(&source, blocker_project_id)?;
                if source.retired || source.task_state == Some(TaskState::Canceled) {
                    return Err(Error::Conflict("blocker is canceled or retired".into()));
                }
                compat_graph::ProposedEdge {
                    source: source.id,
                    target: target.id,
                    edge_type: EdgeType::Blocks,
                }
                .check_cycle(tx, p.workspace_id)
                .await?;
                let id = Uuid::new_v4();
                sqlx::query("INSERT INTO cross_project_dependencies
                    (id,source_workspace,source_project,source,target_workspace,target_project,target,added_by)
                    VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                    .bind(id).bind(blocker_workspace_id).bind(blocker_project_id).bind(blocker_id)
                    .bind(p.workspace_id).bind(self.project_id).bind(target.id).bind(&p.actor_id)
                    .execute(&mut **tx).await.map_err(|e|normalize_db(e.into()))?;
                Ok((id, "Added a cross-project dependency"))
            }
            Change::Remove { edge_id } => {
                // Removal needs only the dependent's authority so a revoked
                // blocker workspace cannot leave an irreparable hold.
                let n=sqlx::query("UPDATE cross_project_dependencies SET removed_by=$1,removed_at=clock_timestamp()
                    WHERE id=$2 AND target_workspace=$3 AND target_project=$4 AND target=$5 AND removed_at IS NULL")
                    .bind(&p.actor_id).bind(edge_id).bind(p.workspace_id).bind(self.project_id).bind(target.id)
                    .execute(&mut **tx).await?.rows_affected();
                if n == 0 {
                    return Err(Error::NotFound);
                }
                Ok((edge_id, "Removed a cross-project dependency"))
            }
        }
    }
}
