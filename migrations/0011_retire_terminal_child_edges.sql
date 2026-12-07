-- Retire legacy memberships and let the existing edge triggers maintain the
-- ready projection and first-ready clock. Preserve node CAS and revision rows.
LOCK TABLE nodes, edges IN SHARE ROW EXCLUSIVE MODE;

WITH retired AS (
    UPDATE edges e SET deleted=true,version=e.version+1
    FROM nodes child
    WHERE NOT e.deleted AND e.edge_type='parent-child'
      AND child.workspace_id=e.workspace_id AND child.id=e.target AND child.kind='task'
      AND (child.deleted OR child.task_state IN ('completed','canceled'))
    RETURNING e.workspace_id,e.id,e.version,e.source,e.target,to_jsonb(e) AS snapshot
), versions AS (
    INSERT INTO edge_versions(workspace_id,id,version,snapshot)
    SELECT workspace_id,id,version,snapshot FROM retired
), changes AS (
    INSERT INTO change_sets(id,workspace_id,actor_id,name,reason,operations,status,result,applied_at)
    SELECT change_id,workspace_id,'system:migration','Retire terminal child edges',
           'Migration 0011 retired parent edges of completed, canceled, and deleted tasks',
           '[]','applied',jsonb_build_object('change_set_id',change_id,'results','[]'::jsonb),
           clock_timestamp()
    FROM (SELECT workspace_id,gen_random_uuid() AS change_id
          FROM retired GROUP BY workspace_id) scopes
    RETURNING id,workspace_id,actor_id,reason
)
INSERT INTO history_entries(workspace_id,node_ids,entry_id,category,actor_id,operation,reason,change_set_id,data)
SELECT r.workspace_id,ARRAY[r.source,r.target],gen_random_uuid(),'edge',c.actor_id,'removed',c.reason,c.id,r.snapshot
FROM retired r JOIN changes c USING (workspace_id);
