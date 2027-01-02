-- player_rating_credits(game ids): the Israeli rating credits of
-- player_rating_plays(), placed on the row of the credited player's own action
-- and summed per (game, team, action, player), for the per-game tables
-- (docs/superpowers/specs/2026-12-25-player-rating-design.md).
--
-- The actor's credit sits on the play itself. The assister's, stealer's,
-- blocker's and fouled player's sit on their own action (the walk's
-- source_action_id), so a clutch window keeps the credits of the plays inside
-- it. The row is the credited team's perspective row, the one the
-- per-game tables count that player's actions on.
--
--   val_raw   = sum of the credited points value
--   lev_raw   = sum of value x sqrt(leverage)
--   lev_abs_w = sum of abs(value) x sqrt(leverage)
--   val_abs   = sum of abs(value)

DROP FUNCTION IF EXISTS basketball_test.player_rating_credits(int4[]);

CREATE FUNCTION basketball_test.player_rating_credits(p_game_ids int4[])
RETURNS TABLE (
  game_id int4,
  team_id int4,
  action_id int4,
  player_id int4,
  val_raw double precision,
  lev_raw double precision,
  lev_abs_w double precision,
  val_abs double precision
)
LANGUAGE sql
STABLE
SET plan_cache_mode = force_custom_plan
AS $$
WITH games AS (
  SELECT DISTINCT fs.game_id::int4 AS game_id
  FROM basketball_test.final_schedule_mv fs
  WHERE p_game_ids IS NULL OR fs.game_id = ANY (p_game_ids)
)
SELECT g.game_id, r.team_id, r.source_action_id::int4, r.player_id,
       sum(r.val), sum(r.val * sqrt(r.lev)), sum(abs(r.val) * sqrt(r.lev)), sum(abs(r.val))
FROM games g
CROSS JOIN LATERAL basketball_test.player_rating_plays('il', g.game_id) r
GROUP BY g.game_id, r.team_id, r.source_action_id, r.player_id
$$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_credits(int4[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION basketball_test.player_rating_credits(int4[]) TO service_role;
