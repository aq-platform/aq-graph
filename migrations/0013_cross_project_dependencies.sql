-- Keep cross-workspace constraints out of workspace-local contexts, revision snapshots
-- and change-set replay. Removing a project or deleting a prerequisite must never
-- silently release a dependent. The owner can unlink it from the dependent side.
CREATE TABLE cross_project_dependencies (
    id uuid PRIMARY KEY,
    source_workspace uuid NOT NULL,
    source_project uuid NOT NULL,
    source uuid NOT NULL,
    target_workspace uuid NOT NULL,
    target_project uuid NOT NULL,
    target uuid NOT NULL,
    added_by text NOT NULL,
    added_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    removed_by text,
    removed_at timestamptz,
    CHECK ((removed_by IS NULL) = (removed_at IS NULL)),
    CHECK (source_project <> target_project AND source <> target),
    FOREIGN KEY (source_workspace, source) REFERENCES nodes(workspace_id, id),
    FOREIGN KEY (target_workspace, target) REFERENCES nodes(workspace_id, id)
);
CREATE UNIQUE INDEX cross_dependencies_live ON cross_project_dependencies(source,target)
    WHERE removed_at IS NULL;
CREATE INDEX cross_dependencies_in ON cross_project_dependencies(target_workspace,target,id)
    WHERE removed_at IS NULL;
CREATE INDEX cross_dependencies_out ON cross_project_dependencies(source_workspace,source,id)
    WHERE removed_at IS NULL;

CREATE VIEW active_cross_dependencies AS
    SELECT d.*, (NOT n.deleted AND n.task_state='completed'
        AND n.metadata->>'aq:project_id' IS NOT DISTINCT FROM d.source_project::text) AS satisfied
    FROM cross_project_dependencies d JOIN nodes n ON n.id=d.source
    WHERE d.removed_at IS NULL;

-- The existing deferred local readiness clocks and cross-workspace events
-- must agree with the scheduler even when a draft is activated in a batch.
CREATE FUNCTION guard_cross_project_clock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM active_cross_dependencies d WHERE d.target_workspace=NEW.workspace_id
        AND d.target=NEW.node_id AND NOT d.satisfied) THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER cross_project_clock_guard BEFORE UPDATE OF first_ready_at ON task_first_ready
    FOR EACH ROW WHEN (OLD.first_ready_at IS NULL AND NEW.first_ready_at IS NOT NULL)
    EXECUTE FUNCTION guard_cross_project_clock();

CREATE FUNCTION record_cross_project_completion() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE dependent record;
BEGIN
    FOR dependent IN SELECT target_workspace,target FROM cross_project_dependencies
        WHERE source=NEW.id AND removed_at IS NULL LOOP
        PERFORM record_task_first_ready(dependent.target_workspace, dependent.target, false);
    END LOOP;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER cross_project_completion AFTER UPDATE OF task_state,deleted,metadata ON nodes
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.task_state='completed' AND NOT NEW.deleted AND
        (OLD.task_state IS DISTINCT FROM NEW.task_state OR OLD.deleted
         OR OLD.metadata->>'aq:project_id' IS DISTINCT FROM NEW.metadata->>'aq:project_id'))
    EXECUTE FUNCTION record_cross_project_completion();

CREATE FUNCTION record_cross_project_removal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM record_task_first_ready(OLD.target_workspace, OLD.target, false);
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER cross_project_removal AFTER UPDATE OF removed_at ON cross_project_dependencies
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (OLD.removed_at IS NULL AND NEW.removed_at IS NOT NULL)
    EXECUTE FUNCTION record_cross_project_removal();
