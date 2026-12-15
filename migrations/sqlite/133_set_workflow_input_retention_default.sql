-- Migration 133: reserved. Postgres moves the workflow_input retention
-- default to statement time here; the SQLite default is unchanged.

SELECT 1;
