-- player_rating_constants(season, clutch window): the league-season constants of
-- the player rating (docs/superpowers/specs/2026-12-25-player-rating-design.md):
--
--   n     = sum(lev_abs_w) / sum(val_abs)      the leverage weights' scale
--   k_val = sum(val_raw) / sum(poss)           Value per possession on the floor
--   k_lev = sum(lev_raw) / n / sum(poss)       Leverage value per possession
--   u     = sum(used_poss) / sum(poss)         used possessions per possession
--
-- over every player of the league-season (from its first regular-season game,
-- season_starts, as player_traditional_stats_mv) under the same clutch window,
-- and no other filter: 0 is an average player whatever the table is cut to.
-- No clutch window reads player_traditional_by_game, the standard window
-- (5 points, 5:00, unrestricted overtime) default_clutch_player_totals_by_game,
-- any other window the action rows; p_force_actions reads the action rows for
-- every window (the gate that the three sources agree).

DROP FUNCTION IF EXISTS basketball_test.player_rating_constants(integer, integer, text, integer, boolean, boolean);

CREATE FUNCTION basketball_test.player_rating_constants(
  p_game_year integer,
  p_max_margin integer DEFAULT NULL,
  p_margin_status text DEFAULT 'all',
  p_max_time_remaining integer DEFAULT NULL,
  p_ot_margin_filter boolean DEFAULT FALSE,
  p_force_actions boolean DEFAULT FALSE
)
RETURNS TABLE (k_val double precision, k_lev double precision, n double precision, u double precision)
LANGUAGE sql
STABLE
SET plan_cache_mode = force_custom_plan
AS $$
WITH opts AS (
  SELECT COALESCE(NULLIF(btrim(p_margin_status), ''), 'all') AS status,
         p_max_margin IS NULL AND p_max_time_remaining IS NULL
           AND COALESCE(NULLIF(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT COALESCE(p_ot_margin_filter, FALSE) AS no_clutch,
         COALESCE(p_max_margin = 5 AND p_max_time_remaining = 300
           AND COALESCE(NULLIF(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT COALESCE(p_ot_margin_filter, FALSE), FALSE) AS standard
),
season_games AS (
  SELECT s.game_id
  FROM basketball_test.schedule s
  JOIN basketball_test.season_starts ss ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
  WHERE s.game_year = p_game_year
),
from_tables AS (
  SELECT sum(f.val_raw) AS val_raw, sum(f.lev_raw) AS lev_raw, sum(f.lev_abs_w) AS lev_abs_w,
         sum(f.val_abs) AS val_abs, sum(f.used_poss)::double precision AS used, sum(f.poss_on_floor)::double precision AS poss
  FROM (
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.poss_on_floor
    FROM basketball_test.player_traditional_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT no_clutch FROM opts) AND NOT p_force_actions
    UNION ALL
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.poss_on_floor
    FROM basketball_test.default_clutch_player_totals_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT standard FROM opts) AND NOT p_force_actions
  ) f
),
acts AS MATERIALIZED (
  SELECT a.*
  FROM basketball_test.player_stats_actions_by_game a
  JOIN season_games g ON g.game_id = a.game_id
  CROSS JOIN opts o
  WHERE (p_force_actions OR NOT (o.no_clutch OR o.standard))
    AND (a.is_overtime OR p_max_time_remaining IS NULL
         OR a.regulation_seconds_remaining <= p_max_time_remaining)
    AND (
      (a.is_overtime AND NOT COALESCE(p_ot_margin_filter, FALSE))
      OR (p_max_margin IS NULL OR a.pre_abs_margin <= p_max_margin)
         AND (o.status = 'all'
           OR (o.status = 'leading' AND a.pre_status > 0)
           OR (o.status = 'trailing' AND a.pre_status < 0)
           OR (o.status = 'tied' AND a.pre_status = 0))
    )
),
from_actions AS (
  SELECT
    (SELECT sum(a.val_raw) FROM acts a WHERE a.action_player_id > 0) AS val_raw,
    (SELECT sum(a.lev_raw) FROM acts a WHERE a.action_player_id > 0) AS lev_raw,
    (SELECT sum(a.lev_abs_w) FROM acts a WHERE a.action_player_id > 0) AS lev_abs_w,
    (SELECT sum(a.val_abs) FROM acts a WHERE a.action_player_id > 0) AS val_abs,
    (SELECT sum(a.used_poss)::double precision FROM acts a WHERE a.action_player_id > 0) AS used,
    -- every player on the floor for each possession: the credited lineup's players
    (SELECT count(*)::double precision
       FROM acts a
       JOIN (SELECT DISTINCT ll.game_id, ll.team_id, ll.lineup_hash, ll.player_id
               FROM basketball_test.lineups_lookup ll
              WHERE ll.game_year = p_game_year AND COALESCE(ll.is_on_verdict, 0)::int = 1) lm
         ON lm.game_id = a.game_id AND lm.team_id = a.team_id AND lm.lineup_hash = a.credit_lineup_hash
      WHERE a.type_lineup = 'offense' AND a.possession_flag = 1 AND a.credit_lineup_hash IS NOT NULL) AS poss
),
totals AS (
  SELECT * FROM from_tables WHERE (SELECT no_clutch OR standard FROM opts) AND NOT p_force_actions
  UNION ALL
  SELECT * FROM from_actions WHERE p_force_actions OR NOT (SELECT no_clutch OR standard FROM opts)
)
SELECT t.val_raw / NULLIF(t.poss, 0),
       t.lev_raw / NULLIF(t.lev_abs_w / NULLIF(t.val_abs, 0), 0) / NULLIF(t.poss, 0),
       t.lev_abs_w / NULLIF(t.val_abs, 0),
       t.used / NULLIF(t.poss, 0)
FROM totals t
$$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_constants(integer, integer, text, integer, boolean, boolean) FROM PUBLIC;
