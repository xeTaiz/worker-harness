"""Schema v2: one worker row per Tailnet node (CONTRACTS §5).

A Tailnet node may be bound to at most one worker row. Duplicate bindings left
by v1 keep only the most recently heard row; the others lose the binding and go
offline (they re-bind or are superseded on their next registration).
"""

VERSION = 2

SQL = """
UPDATE workers SET tailnet_node_id = NULL, status = 'offline'
WHERE tailnet_node_id IS NOT NULL AND id NOT IN (
    SELECT id FROM (
        SELECT id, ROW_NUMBER() OVER (
            PARTITION BY tailnet_node_id ORDER BY last_heartbeat IS NULL, last_heartbeat DESC, id
        ) AS rank
        FROM workers WHERE tailnet_node_id IS NOT NULL
    ) WHERE rank = 1
);
DROP INDEX workers_by_node;
CREATE UNIQUE INDEX workers_by_node ON workers(tailnet_node_id) WHERE tailnet_node_id IS NOT NULL;
"""
