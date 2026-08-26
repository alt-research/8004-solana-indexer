ALTER TABLE "Agent" ADD COLUMN "isBurned" BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE "Agent" ADD COLUMN "burnedAt" DATETIME;
ALTER TABLE "Agent" ADD COLUMN "lifecycleCheckedAt" DATETIME;

CREATE INDEX "Agent_isBurned_lifecycleCheckedAt_idx"
ON "Agent"("isBurned", "lifecycleCheckedAt");
