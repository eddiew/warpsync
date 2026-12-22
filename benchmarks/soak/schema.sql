CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE TABLE tasks (id text PRIMARY KEY, workspace_id text NOT NULL, body text NOT NULL);
CREATE INDEX ON tasks (workspace_id);
INSERT INTO tasks SELECT 't' || n, 'w' || (n % 3000), repeat('x', 300) FROM generate_series(0, 14999) n;
ANALYZE tasks;
