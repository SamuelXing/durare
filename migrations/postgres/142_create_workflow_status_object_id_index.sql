-- Migration 142: Lists workflows by object ID, with or without the object's
-- type. Built as migration 140's index is.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_object_id" ON "workflow_status" ("object_id", "created_at") INCLUDE ("application_name") WHERE "object_id" IS NOT NULL;
