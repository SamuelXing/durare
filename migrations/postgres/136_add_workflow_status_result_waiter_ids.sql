-- Migration 136: Workflows SUSPENDED awaiting this one's result; woken when
-- it completes.

ALTER TABLE "workflow_status"
    ADD COLUMN IF NOT EXISTS "result_waiter_ids" TEXT[] DEFAULT NULL;
