-- Migration 132: reserved. Postgres rewrites the enqueue_workflow SQL
-- function here and moves the workflow_status timestamp defaults to statement
-- time; SQLite has no such function and its defaults are unchanged.

SELECT 1;
