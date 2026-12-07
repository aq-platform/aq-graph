-- Exact label membership (`labels @> '["<label>"]'`) for label-filtered task
-- lists, record lists and label progress. jsonb_path_ops indexes array
-- elements and serves only containment, which is the only label operator
-- these reads use. Label prefixes have no index form and scan the requested
-- workspaces' live rows (docs/performance/label-reads/README.md).
CREATE INDEX nodes_labels ON nodes USING gin (labels jsonb_path_ops) WHERE NOT deleted;
