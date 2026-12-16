-- Migration 137: Durable object a workflow method runs on.

ALTER TABLE "workflow_status" ADD COLUMN IF NOT EXISTS "object_name" TEXT DEFAULT NULL;
ALTER TABLE "workflow_status" ADD COLUMN IF NOT EXISTS "object_id" TEXT DEFAULT NULL;
