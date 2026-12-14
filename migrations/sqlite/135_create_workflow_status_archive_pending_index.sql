-- Migration 135: Partial index for each application's archiver, which scans
-- its own rows in completion order. Empty unless archiving is configured.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_archive_pending" ON "workflow_status" ("application_name", "completed_at", "workflow_uuid") WHERE "archive_pending" IS TRUE;
