-- player_rating_credits(game ids): the Israeli rating credits of
-- player_rating_plays(), placed on the row of the credited player's own action
-- and summed per (game, team, action, player), for the per-game tables
-- (docs/superpowers/specs/2026-12-25-player-rating-design.md).
--
-- The actor's credit sits on the play itself. The assister's, stealer's,
-- blocker's and fouled player's sit on their own action, the one whose
-- parent_action_id is the play, so a clutch window keeps the credits of the
-- plays inside it. The row is the credited team's perspective row, the one the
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
),
credit AS (
  SELECT g.game_id, r.team_id, r.action_id::int4 AS play_id, r.player_id, r.kind, r.val, r.lev
  FROM games g
  CROSS JOIN LATERAL basketball_test.player_rating_plays('il', g.game_id) r
),
placed AS (
  SELECT c.game_id, c.team_id, c.player_id, c.val, c.lev,
         CASE WHEN c.kind IN ('assist', 'steal', 'block', 'foul drawn') THEN
           (SELECT min(d.id)::int4
              FROM basketball_test.df_pts_poss_lineups_longer_mv d
             WHERE d.game_id = c.game_id
               -- an and-one's player fouled hangs off the shot the foul hangs off
               AND (d.parent_action_id = c.play_id
                    OR (c.kind = 'foul drawn' AND d.parent_action_id =
                          (SELECT f.parent_action_id FROM basketball_test.df_pts_poss_lineups_longer_mv f
                            WHERE f.game_id = c.game_id AND f.id = c.play_id LIMIT 1)))
               AND d.team_id = c.team_id AND d.player_id = c.player_id
               AND d.type = CASE c.kind WHEN 'foul drawn' THEN 'foul-drawn' ELSE c.kind END)
         ELSE c.play_id END AS action_id
  FROM credit c
)
SELECT p.game_id, p.team_id, p.action_id, p.player_id,
       sum(p.val), sum(p.val * sqrt(p.lev)), sum(abs(p.val) * sqrt(p.lev)), sum(abs(p.val))
FROM placed p
GROUP BY p.game_id, p.team_id, p.action_id, p.player_id
$$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_credits(int4[]) FROM PUBLIC;
