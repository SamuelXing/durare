-- Migration 140: Lists one type of durable object's workflows by date;
-- ordinary workflows add no entries. Built inside the migration transaction,
-- with the table locked for one scan of it.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_object" ON "workflow_status" ("object_name", "created_at") INCLUDE ("application_name") WHERE "object_name" IS NOT NULL;
