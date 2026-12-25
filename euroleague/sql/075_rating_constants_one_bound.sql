-- 075: the player rating's constants answer a one-bound clutch window
-- (2026-12-25, deferred minor M5 of the player-rating review).
--
-- A clutch window with one bound (5 points and no time limit, or 5:00 and no
-- margin) made the "standard window" test NULL instead of false, so neither
-- the season tables nor the action rows were read: player_rating_constants
-- returned no row and the custom-clutch reader, which cross joins it,
-- returned no players. The test is now coalesced to false. Same signature,
-- CREATE OR REPLACE: grants and callers are untouched. The Israeli twin is
-- sql/functions/player_rating_constants.sql (same edit, same day); both are
-- pinned in app/tests/testthat/test-player-rating-db.R.

CREATE OR REPLACE FUNCTION euroleague.player_rating_constants(
  p_competition text,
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
SET search_path TO 'pg_catalog', 'euroleague', 'public'
SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH opts AS (
  SELECT coalesce(nullif(btrim(p_competition), ''), 'E') AS competition,
         coalesce(nullif(btrim(p_margin_status), ''), 'all') AS status,
         p_max_margin IS NULL AND p_max_time_remaining IS NULL
           AND coalesce(nullif(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT coalesce(p_ot_margin_filter, FALSE) AS no_clutch,
         coalesce(p_max_margin = 5 AND p_max_time_remaining = 300
           AND coalesce(nullif(btrim(p_margin_status), ''), 'all') = 'all'
           AND NOT coalesce(p_ot_margin_filter, FALSE), FALSE) AS standard
),
season_games AS MATERIALIZED (
  SELECT s.game_id
  FROM euroleague.schedule s CROSS JOIN opts o
  WHERE s.competition = o.competition AND s.season::integer = p_game_year
),
from_tables AS (
  SELECT sum(f.val_raw) AS val_raw, sum(f.lev_raw) AS lev_raw, sum(f.lev_abs_w) AS lev_abs_w,
         sum(f.val_abs) AS val_abs, sum(f.used_poss)::double precision AS used, sum(f.poss)::double precision AS poss
  FROM (
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.poss_on_floor AS poss
    FROM euroleague.player_traditional_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT no_clutch FROM opts) AND NOT p_force_actions
    UNION ALL
    SELECT t.val_raw, t.lev_raw, t.lev_abs_w, t.val_abs, t.used_poss, t.floor_possessions
    FROM euroleague.default_clutch_player_totals_by_game t
    JOIN season_games g ON g.game_id = t.game_id
    WHERE (SELECT standard FROM opts) AND NOT p_force_actions
  ) f
),
acts AS MATERIALIZED (
  SELECT a.*
  FROM euroleague.player_stats_action_context a
  JOIN season_games g ON g.game_id = a.game_id
  CROSS JOIN opts o
  WHERE (p_force_actions OR NOT (o.no_clutch OR o.standard))
    AND (a.is_overtime OR p_max_time_remaining IS NULL
         OR a.regulation_seconds_remaining <= p_max_time_remaining)
    AND (
      (a.is_overtime AND NOT coalesce(p_ot_margin_filter, FALSE))
      OR (p_max_margin IS NULL OR a.pre_abs_margin <= p_max_margin)
         AND (o.status = 'all'
           OR (o.status = 'leading' AND a.pre_status > 0)
           OR (o.status = 'trailing' AND a.pre_status < 0)
           OR (o.status = 'tied' AND a.pre_status = 0))
    )
),
lineup_map AS MATERIALIZED (
  SELECT DISTINCT l.game_id, l.team_id, l.own_lineup, u.player_id
  FROM euroleague.lineup_totals_by_game l
  JOIN season_games g ON g.game_id = l.game_id
  CROSS JOIN LATERAL unnest(l.player_ids) u(player_id)
  WHERE l.type_lineup = 'offense'
    AND (p_force_actions OR NOT (SELECT no_clutch OR standard FROM opts))
),
from_actions AS (
  SELECT
    (SELECT sum(a.val_raw) FROM acts a WHERE a.action_player_id IS NOT NULL) AS val_raw,
    (SELECT sum(a.lev_raw) FROM acts a WHERE a.action_player_id IS NOT NULL) AS lev_raw,
    (SELECT sum(a.lev_abs_w) FROM acts a WHERE a.action_player_id IS NOT NULL) AS lev_abs_w,
    (SELECT sum(a.val_abs) FROM acts a WHERE a.action_player_id IS NOT NULL) AS val_abs,
    (SELECT sum(a.used_poss)::double precision FROM acts a WHERE a.action_player_id IS NOT NULL) AS used,
    -- every player on the floor for each possession end (the physical lineup,
    -- as the standard window's floor_possessions)
    (SELECT count(*)::double precision
       FROM (SELECT DISTINCT a.game_id, a.team_id, a.own_lineup, a.source_event_order
               FROM acts a
              WHERE a.type_lineup = 'offense' AND a.possession_flag = 1
                AND a.own_lineup IS NOT NULL) pe
       JOIN lineup_map lm
         ON lm.game_id = pe.game_id AND lm.team_id = pe.team_id AND lm.own_lineup = pe.own_lineup) AS poss
),
totals AS (
  SELECT * FROM from_tables WHERE (SELECT no_clutch OR standard FROM opts) AND NOT p_force_actions
  UNION ALL
  SELECT * FROM from_actions WHERE p_force_actions OR NOT (SELECT no_clutch OR standard FROM opts)
)
SELECT t.val_raw / nullif(t.poss, 0),
       t.lev_raw / nullif(t.lev_abs_w / nullif(t.val_abs, 0), 0) / nullif(t.poss, 0),
       t.lev_abs_w / nullif(t.val_abs, 0),
       t.used / nullif(t.poss, 0)
FROM totals t
$function$;

REVOKE ALL ON FUNCTION euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean) TO service_role;
