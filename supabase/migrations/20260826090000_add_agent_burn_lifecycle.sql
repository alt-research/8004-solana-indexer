ALTER TABLE agents
  ADD COLUMN IF NOT EXISTS is_burned BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS burned_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS lifecycle_checked_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_agents_lifecycle_check
  ON agents(lifecycle_checked_at ASC NULLS FIRST, asset ASC)
  WHERE status = 'FINALIZED' AND is_burned = FALSE;

CREATE INDEX IF NOT EXISTS idx_agents_graphql_active_created_asset
  ON agents(created_at DESC, asset DESC)
  WHERE status != 'ORPHANED' AND is_burned = FALSE;

CREATE OR REPLACE VIEW leaderboard AS
SELECT
  asset, owner, collection, nft_name, agent_uri,
  trust_tier, quality_score, confidence, risk_score,
  diversity_ratio, feedback_count, sort_key
FROM agents
WHERE trust_tier >= 2
  AND status != 'ORPHANED'
  AND is_burned = FALSE
ORDER BY sort_key DESC, asset ASC;

CREATE OR REPLACE VIEW global_stats AS
WITH (security_invoker = true) AS
SELECT
  (SELECT COUNT(*) FROM agents WHERE status != 'ORPHANED' AND is_burned = FALSE) AS total_agents,
  (SELECT COUNT(*) FROM collection_pointers) AS total_collections,
  (SELECT COUNT(*) FROM feedbacks WHERE status != 'ORPHANED') AS total_feedbacks,
  (SELECT COUNT(*) FROM agents WHERE status != 'ORPHANED' AND is_burned = FALSE AND trust_tier = 4) AS platinum_agents,
  (SELECT COUNT(*) FROM agents WHERE status != 'ORPHANED' AND is_burned = FALSE AND trust_tier = 3) AS gold_agents,
  (SELECT ROUND(AVG(quality_score), 0) FROM agents WHERE status != 'ORPHANED' AND is_burned = FALSE AND feedback_count > 0) AS avg_quality;

GRANT SELECT ON leaderboard TO anon;
GRANT SELECT ON leaderboard TO authenticated;
GRANT SELECT ON global_stats TO anon;
GRANT SELECT ON global_stats TO authenticated;
