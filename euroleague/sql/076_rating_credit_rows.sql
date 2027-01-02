-- 076: the rating's credits read the row they belong on from the walk
-- (2027-01-02; docs/sql_query_rules.md rules 2, 4, 5 and 6).
--
-- player_rating_credits() searched euroleague.wpa_actions_v for each partner's
-- and passer's own row. The planner flattened that per-game read into one join
-- on game_id, so every call worked through all earlier games first: a batch of
-- 10 games took 17 s at the start of the list and 163 s at the end, where a
-- load's new games are. The walk already holds that row and now returns it
-- (player_rating_plays.source_action_id), so the search is gone. Same output.
-- Needs sql/functions/player_rating_plays.sql of the same day; apply both with
-- scripts/apply_rating_credit_rows.R. Same signature: the grants stay.

CREATE OR REPLACE FUNCTION euroleague.player_rating_credits(p_game_ids bigint[])
RETURNS TABLE (
  game_id bigint,
  team_id bigint,
  source_event_order integer,
  player_id bigint,
  val_raw double precision,
  lev_raw double precision,
  lev_abs_w double precision,
  val_abs double precision
)
LANGUAGE sql
STABLE
SET search_path TO 'pg_catalog', 'euroleague', 'public'
SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH games AS (
  SELECT DISTINCT s.game_id
  FROM euroleague.schedule s
  WHERE p_game_ids IS NULL OR s.game_id = ANY (p_game_ids)
)
SELECT g.game_id, r.team_id::bigint, r.source_action_id::integer, r.player_id::bigint,
       sum(r.val), sum(r.val * sqrt(r.lev)), sum(abs(r.val) * sqrt(r.lev)), sum(abs(r.val))
FROM games g
CROSS JOIN LATERAL basketball_test.player_rating_plays('euro', g.game_id::integer) r
GROUP BY g.game_id, r.team_id, r.source_action_id, r.player_id
$function$;
