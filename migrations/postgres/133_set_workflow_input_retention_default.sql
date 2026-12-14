-- Migration 133: Default workflow_input.retention_timestamp to statement time,
-- as migration 132 does for the status row, so an input is never stamped
-- before its row's created_at.

ALTER TABLE "workflow_input"
    ALTER COLUMN "retention_timestamp" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint;
