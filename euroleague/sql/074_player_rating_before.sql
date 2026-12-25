-- 074 rollback: the live bodies before 074 (read from the database 2026-12-25).
-- Puts back the functions, the action-context view and the season view, and
-- drops the side table euroleague.player_rating_actions. The eight columns on
-- player_traditional_by_game and default_clutch_player_totals_by_game stay
-- (unread once the readers are back; drop them to finish).

DROP FUNCTION IF EXISTS euroleague.player_rating_credits(bigint[]);
DROP FUNCTION IF EXISTS euroleague.refresh_player_rating_actions_for_games(bigint[]);
DROP FUNCTION IF EXISTS euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean);

CREATE OR REPLACE FUNCTION euroleague.refresh_player_stats_actions_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE target_ids BIGINT[]; inserted_count BIGINT:=0;
BEGIN
 IF game_ids IS NULL OR array_length(game_ids,1) IS NULL THEN
  SELECT array_agg(game_id ORDER BY game_id) INTO target_ids FROM euroleague.schedule;
  DELETE FROM euroleague.player_stats_actions_by_game;
 ELSE
  SELECT array_agg(DISTINCT x ORDER BY x) INTO target_ids FROM unnest(game_ids) x;
  DELETE FROM euroleague.player_stats_actions_by_game WHERE game_id=ANY(target_ids);
 END IF;
 IF target_ids IS NULL THEN RETURN 0; END IF;
 INSERT INTO euroleague.player_stats_actions_by_game(
  game_id,team_id,source_event_order,own_lineup,segment_id,event_elapsed_seconds,
  type_lineup,possession_flag,action_player_id,points,play_type,turnovers,fgm,fga,
  fg3_made,fg3_att,ft_attempts,ts_possessions,is_overtime,
  regulation_seconds_remaining,pre_margin,pre_abs_margin,pre_status,
  own_starters,opp_starters,fg2_made,fg2_att,orebounds,oreb_opportunities,steals,
  credit_own_lineup,credit_own_starters,credit_opp_starters)
 SELECT atc.game_id,atc.team_id,atc.source_event_order,atc.own_lineup,atc.segment_id,
  atc.event_elapsed_seconds,atc.type_lineup,atc.possession_flag,atc.action_player_id,
  atc.points,atc.play_type,atc.turnovers,atc.fgm,atc.fga,atc.fg3_made,atc.fg3_att,
  atc.ft_attempts,atc.ts_possessions,(atc.period>4),
  greatest(2400-atc.event_elapsed_seconds,0)::numeric,
  (atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END),
  abs((atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END)),
  sign((atc.own_team_score-CASE WHEN atc.event_team_id=atc.team_id THEN atc.points ELSE 0 END)
    -(atc.opp_team_score-CASE WHEN atc.event_team_id=atc.opponent_team_id THEN atc.points ELSE 0 END))::smallint,
  atc.own_starters,atc.opp_starters,atc.fg2_made,atc.fg2_att,
  atc.orebounds,atc.oreb_opportunities,atc.steals,
  atc.credit_own_lineup,atc.credit_own_starters,atc.credit_opp_starters
 FROM euroleague.action_team_context_actions atc
 WHERE atc.game_id=ANY(target_ids);
 GET DIAGNOSTICS inserted_count=ROW_COUNT; RETURN inserted_count;
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.refresh_default_clutch_player_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  target_game_ids BIGINT[];
  inserted_count BIGINT := 0;
BEGIN
  IF game_ids IS NULL OR array_length(game_ids, 1) IS NULL THEN
    SELECT array_agg(s.game_id ORDER BY s.game_id) INTO target_game_ids
    FROM euroleague.schedule s;
    DELETE FROM euroleague.default_clutch_player_totals_by_game;
  ELSE
    SELECT array_agg(DISTINCT x ORDER BY x) INTO target_game_ids
    FROM unnest(game_ids) x;
    DELETE FROM euroleague.default_clutch_player_totals_by_game c
    WHERE c.game_id = ANY(target_game_ids);
  END IF;

  IF target_game_ids IS NULL OR array_length(target_game_ids, 1) IS NULL THEN
    RETURN 0;
  END IF;

  INSERT INTO euroleague.default_clutch_player_totals_by_game (
    game_id, team_id, player_id, pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta, player_ts_poss, player_tov,
    floor_possessions, derivation_version
  )
  WITH clutch_rows AS MATERIALIZED (
    SELECT atc.*
    FROM euroleague.action_team_context_actions atc
    WHERE atc.game_id = ANY(target_game_ids)
      AND atc.type_lineup = 'offense'
      AND euroleague.clutch_event_qualifies(
        atc.period, atc.event_elapsed_seconds,
        atc.own_team_score - CASE WHEN atc.event_team_id = atc.team_id THEN atc.points ELSE 0 END,
        atc.opp_team_score - CASE WHEN atc.event_team_id = atc.opponent_team_id THEN atc.points ELSE 0 END,
        5, 'all', 300, false
      )
  ),
  box AS (
    SELECT
      atc.game_id,
      atc.team_id,
      atc.action_player_id AS player_id,
      sum(atc.points)::numeric AS pts,
      sum(atc.orebounds + CASE WHEN atc.play_type = 'D' THEN 1 ELSE 0 END)::numeric AS reb,
      sum(atc.orebounds)::numeric AS oreb,
      sum(CASE WHEN atc.play_type = 'D' THEN 1 ELSE 0 END)::numeric AS dreb,
      sum(CASE WHEN atc.play_type = 'AS' THEN 1 ELSE 0 END)::numeric AS ast,
      sum(CASE WHEN atc.play_type = 'ST' THEN 1 ELSE 0 END)::numeric AS stl,
      sum(CASE WHEN atc.play_type = 'FV' THEN 1 ELSE 0 END)::numeric AS blk,
      sum(atc.turnovers)::numeric AS tov,
      sum(atc.fg2_made)::numeric AS fg2m,
      sum(atc.fg2_att)::numeric AS fg2a,
      sum(atc.fg3_made)::numeric AS fg3m,
      sum(atc.fg3_att)::numeric AS fg3a,
      sum(CASE WHEN atc.play_type = 'FTM' THEN 1 ELSE 0 END)::numeric AS ftm,
      sum(atc.ft_attempts)::numeric AS fta,
      sum(atc.ts_possessions)::numeric AS player_ts_poss,
      sum(atc.turnovers)::numeric AS player_tov
    FROM clutch_rows atc
    JOIN euroleague.players p ON p.player_id = atc.action_player_id
    WHERE atc.action_player_id IS NOT NULL
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
    GROUP BY atc.game_id, atc.team_id, atc.action_player_id
  ),
  -- Physical lineup (own_lineup, not credit_own_lineup) on each possession end.
  floor AS (
    SELECT atc.game_id, atc.team_id, fr.player_id,
           sum(atc.possession_flag)::numeric AS floor_possessions
    FROM clutch_rows atc
    CROSS JOIN LATERAL unnest(atc.own_lineup) AS on_floor(source_player_name)
    JOIN euroleague.full_rosters fr
      ON fr.game_id = atc.game_id AND fr.team_id = atc.team_id
     AND fr.source_player_name = on_floor.source_player_name
    JOIN euroleague.players p ON p.player_id = fr.player_id
    WHERE atc.possession_flag > 0
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
    GROUP BY atc.game_id, atc.team_id, fr.player_id
  )
  SELECT
    game_id, team_id, player_id,
    coalesce(b.pts, 0), coalesce(b.reb, 0), coalesce(b.oreb, 0), coalesce(b.dreb, 0),
    coalesce(b.ast, 0), coalesce(b.stl, 0), coalesce(b.blk, 0), coalesce(b.tov, 0),
    coalesce(b.fg2m, 0), coalesce(b.fg2a, 0), coalesce(b.fg3m, 0), coalesce(b.fg3a, 0),
    coalesce(b.ftm, 0), coalesce(b.fta, 0), coalesce(b.player_ts_poss, 0),
    coalesce(b.player_tov, 0), coalesce(f.floor_possessions, 0),
    'default-clutch-player-v2'
  FROM box b
  FULL JOIN floor f USING (game_id, team_id, player_id);

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.refresh_player_traditional_by_game_for_games(p_game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
AS $function$
DECLARE
  inserted_count bigint := 0;
BEGIN
  IF p_game_ids IS NULL OR array_length(p_game_ids, 1) IS NULL THEN
    DELETE FROM euroleague.player_traditional_by_game;
  ELSE
    DELETE FROM euroleague.player_traditional_by_game
    WHERE game_id = ANY(p_game_ids);
  END IF;

  INSERT INTO euroleague.player_traditional_by_game (
    competition, game_year, game_id, team_id, player_id, load_run_id,
    gp, poss_on_floor, minutes,
    pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta,
    player_ts_poss, player_tov, team_ts_poss, team_tov, team_poss,
    derivation_version, derived_at
  )
  WITH roster AS MATERIALIZED (
    SELECT s.competition, s.season::integer AS game_year,
      fr.game_id, fr.team_id, fr.player_id, fr.load_run_id,
      coalesce((fr.boxscore_stats ->> 'Points')::numeric, 0) pts,
      coalesce((fr.boxscore_stats ->> 'TotalRebounds')::numeric, 0) reb,
      coalesce((fr.boxscore_stats ->> 'OffensiveRebounds')::numeric, 0) oreb,
      coalesce((fr.boxscore_stats ->> 'DefensiveRebounds')::numeric, 0) dreb,
      coalesce((fr.boxscore_stats ->> 'Assistances')::numeric, 0) ast,
      coalesce((fr.boxscore_stats ->> 'Steals')::numeric, 0) stl,
      coalesce((fr.boxscore_stats ->> 'BlocksFavour')::numeric, 0) blk,
      coalesce((fr.boxscore_stats ->> 'Turnovers')::numeric, 0) tov,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsMade2')::numeric, 0) fg2m,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsAttempted2')::numeric, 0) fg2a,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsMade3')::numeric, 0) fg3m,
      coalesce((fr.boxscore_stats ->> 'FieldGoalsAttempted3')::numeric, 0) fg3a,
      coalesce((fr.boxscore_stats ->> 'FreeThrowsMade')::numeric, 0) ftm,
      coalesce((fr.boxscore_stats ->> 'FreeThrowsAttempted')::numeric, 0) fta
    FROM euroleague.full_rosters fr
    JOIN euroleague.schedule s ON s.game_id = fr.game_id
    JOIN euroleague.players p ON p.player_id = fr.player_id
    WHERE (p_game_ids IS NULL OR fr.game_id = ANY(p_game_ids))
      AND lower(p.provider_player_id) NOT IN ('team', 'total')
      AND lower(btrim(p.display_name)) NOT IN ('team', 'total')
  ), exposure AS MATERIALIZED (
    -- lineup_totals already carries the resolved five player IDs. Expanding
    -- those five IDs once during publication preserves the legacy reader's
    -- exact lineup seconds without crossing the roster against lineup names.
    SELECT l.game_id, l.team_id, u.player_id,
      coalesce(sum(l.possessions), 0)::numeric AS poss_on_floor,
      coalesce(sum(l.seconds), 0)::numeric / 60.0 AS minutes
    FROM euroleague.lineup_totals_by_game l
    CROSS JOIN LATERAL unnest(l.player_ids) AS u(player_id)
    WHERE l.type_lineup = 'offense'
      AND (p_game_ids IS NULL OR l.game_id = ANY(p_game_ids))
    GROUP BY l.game_id, l.team_id, u.player_id
  ), floor_poss AS MATERIALIZED (
    -- Migration 062: on the floor at a possession end = played the
    -- game, whichever lineup the possession is credited to.
    SELECT DISTINCT a.game_id, a.team_id, u.player_id
    FROM euroleague.player_stats_actions_by_game a
    JOIN euroleague.lineup_totals_by_game l
      ON l.game_id = a.game_id AND l.team_id = a.team_id
     AND l.own_lineup = a.own_lineup AND l.type_lineup = 'offense'
    CROSS JOIN LATERAL unnest(l.player_ids) AS u(player_id)
    WHERE a.type_lineup = 'offense' AND a.possession_flag = 1
      AND (p_game_ids IS NULL OR a.game_id = ANY(p_game_ids))
  ), player_usage AS MATERIALIZED (
    SELECT pf.game_id, pf.team_id, pf.player_id,
      coalesce(sum(pf.player_ts_poss_count), 0)::numeric AS player_ts_poss,
      coalesce(sum(pf.player_tov_count), 0)::numeric AS player_tov
    FROM euroleague.player_four_factors_by_game pf
    WHERE pf.type_lineup = 'offense'
      AND (p_game_ids IS NULL OR pf.game_id = ANY(p_game_ids))
    GROUP BY pf.game_id, pf.team_id, pf.player_id
  ), team_usage AS MATERIALIZED (
    SELECT tf.game_id, tf.team_id,
      coalesce(sum(tf.off_ts_poss), 0)::numeric AS team_ts_poss,
      coalesce(sum(tf.off_tov), 0)::numeric AS team_tov,
      coalesce(sum(tf.off_poss), 0)::numeric AS team_poss
    FROM euroleague.team_four_factors_by_game tf
    WHERE p_game_ids IS NULL OR tf.game_id = ANY(p_game_ids)
    GROUP BY tf.game_id, tf.team_id
  ), typed AS (
    SELECT r.*,
      coalesce(e.poss_on_floor, 0)::numeric AS poss_on_floor,
      coalesce(e.minutes, 0)::numeric AS minutes,
      coalesce(pu.player_ts_poss, 0)::numeric AS player_ts_poss,
      coalesce(pu.player_tov, 0)::numeric AS player_tov,
      coalesce(t.team_ts_poss, 0)::numeric AS team_ts_poss,
      coalesce(t.team_tov, 0)::numeric AS team_tov,
      coalesce(t.team_poss, 0)::numeric AS team_poss,
      (fp.player_id IS NOT NULL) AS on_floor_at_poss
    FROM roster r
    LEFT JOIN exposure e
      ON e.game_id = r.game_id AND e.team_id = r.team_id
     AND e.player_id = r.player_id
    LEFT JOIN player_usage pu
      ON pu.game_id = r.game_id AND pu.team_id = r.team_id
     AND pu.player_id = r.player_id
    LEFT JOIN team_usage t
      ON t.game_id = r.game_id AND t.team_id = r.team_id
    LEFT JOIN floor_poss fp
      ON fp.game_id = r.game_id AND fp.team_id = r.team_id AND fp.player_id = r.player_id
  )
  SELECT competition, game_year, game_id, team_id, player_id, load_run_id,
    1, poss_on_floor, minutes,
    pts, reb, oreb, dreb, ast, stl, blk, tov,
    fg2m, fg2a, fg3m, fg3a, ftm, fta,
    player_ts_poss, player_tov, team_ts_poss, team_tov, team_poss,
    'player-traditional-pergame-v1', now()
  FROM typed
  WHERE minutes > 0 OR poss_on_floor > 0 OR on_floor_at_poss
     OR pts + reb + ast + stl + blk + tov + fg2a + fg3a + fta > 0;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;

DROP FUNCTION IF EXISTS euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer);
CREATE OR REPLACE FUNCTION euroleague.get_player_traditional_pergame(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric)
 LANGUAGE sql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH normalized AS (
  SELECT coalesce(nullif(btrim(p_competition), ''), 'E') competition,
    CASE WHEN nullif(btrim(p_team_ids_csv), '') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_team_ids_csv, '\s+', '', 'g'), ',')::bigint[] END team_ids,
    CASE WHEN nullif(btrim(p_phase_csv), '') IS NULL THEN NULL::text[]
      ELSE string_to_array(p_phase_csv, ',') END phases,
    CASE WHEN nullif(btrim(p_opp_ids_csv), '') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_opp_ids_csv, '\s+', '', 'g'), ',')::bigint[] END opp_ids,
    coalesce(nullif(btrim(p_home_away), ''), 'all') home_away,
    coalesce(nullif(btrim(p_outcome), ''), 'all') outcome,
    nullif(btrim(p_opp_rank_side), '') rank_side,
    coalesce(nullif(btrim(p_opp_rank_metric), ''), 'net') rank_metric
), schedule_ranked AS (
  SELECT fs.*, row_number() OVER (
    PARTITION BY fs.team_id ORDER BY fs.game_date DESC, fs.game_id DESC
  ) team_game_rank
  FROM euroleague.final_schedule_mv fs CROSS JOIN normalized n
  WHERE fs.competition = n.competition AND fs.game_year = p_game_year
), opponent_ranks AS (
  SELECT r.team_id, r.off_rank, r.def_rank, r.net_rank,
    count(*) OVER () team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN normalized n
  WHERE r.competition = n.competition AND r.game_year = p_game_year
), games_filtered AS MATERIALIZED (
  SELECT s.game_id, s.team_id
  FROM schedule_ranked s CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id = s.opp_team_id
  WHERE (p_start_date IS NULL OR s.game_date >= p_start_date)
    AND (p_end_date IS NULL OR s.game_date <= p_end_date)
    AND (n.team_ids IS NULL OR s.team_id = ANY(n.team_ids))
    AND (n.phases IS NULL OR s.phase = ANY(n.phases))
    AND (n.opp_ids IS NULL OR s.opp_team_id = ANY(n.opp_ids))
    AND (n.home_away = 'all' OR n.home_away = 'home' AND s.is_home
      OR n.home_away = 'away' AND NOT s.is_home)
    AND (n.outcome = 'all' OR n.outcome = 'win' AND s.has_won
      OR n.outcome = 'loss' AND NOT s.has_won)
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR n.rank_side = 'top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END <= p_opp_rank_n
      OR n.rank_side = 'bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END
        > r.team_count - p_opp_rank_n)
    AND (p_min_gn IS NULL OR s.round_number >= p_min_gn)
    AND (p_max_gn IS NULL OR s.round_number <= p_max_gn)
    AND (p_last_n_games IS NULL OR s.team_game_rank <= p_last_n_games)
), agg AS (
  SELECT f.team_id, f.player_id, sum(f.gp)::integer gp,
    sum(f.poss_on_floor)::numeric poss_on_floor,
    sum(f.minutes)::numeric minutes,
    sum(f.pts)::numeric pts, sum(f.reb)::numeric reb,
    sum(f.oreb)::numeric oreb, sum(f.dreb)::numeric dreb,
    sum(f.ast)::numeric ast, sum(f.stl)::numeric stl,
    sum(f.blk)::numeric blk, sum(f.tov)::numeric tov,
    sum(f.fg2m)::numeric fg2m, sum(f.fg2a)::numeric fg2a,
    sum(f.fg3m)::numeric fg3m, sum(f.fg3a)::numeric fg3a,
    sum(f.ftm)::numeric ftm, sum(f.fta)::numeric fta,
    sum(f.player_ts_poss)::numeric player_ts_poss,
    sum(f.player_tov)::numeric player_tov,
    sum(f.team_ts_poss)::numeric team_ts_poss,
    sum(f.team_tov)::numeric team_tov,
    sum(f.team_poss)::numeric team_poss
  FROM euroleague.player_traditional_by_game f
  JOIN games_filtered g USING (game_id, team_id)
  WHERE f.competition = (SELECT competition FROM normalized)
    AND f.game_year = p_game_year
  GROUP BY f.team_id, f.player_id
)
SELECT a.team_id, a.player_id, t.display_name,
  euroleague.person_display_name(p.display_name),
  a.gp, a.poss_on_floor, a.minutes,
  a.pts, a.reb, a.oreb, a.dreb, a.ast, a.stl, a.blk,
  NULL::numeric, a.tov,
  a.fg2m + a.fg3m, a.fg2a + a.fg3a,
  round(100 * (a.fg2m + a.fg3m) / nullif(a.fg2a + a.fg3a, 0), 1),
  a.fg3m, a.fg3a, round(100 * a.fg3m / nullif(a.fg3a, 0), 1),
  a.ftm, a.fta, round(100 * a.ftm / nullif(a.fta, 0), 1),
  round(100 * (a.fg2m + 1.5 * a.fg3m) / nullif(a.fg2a + a.fg3a, 0), 1),
  round(100 * a.pts / nullif(2 * a.player_ts_poss, 0), 1),
  round(100 * (a.player_ts_poss + a.player_tov) * a.team_poss
    / nullif((a.team_ts_poss + a.team_tov) * a.poss_on_floor, 0), 1)
FROM agg a
JOIN euroleague.teams t ON t.team_id = a.team_id
JOIN euroleague.players p ON p.player_id = a.player_id
$function$;
REVOKE ALL ON FUNCTION euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) TO app_readonly;

DROP FUNCTION IF EXISTS euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer);
CREATE OR REPLACE FUNCTION euroleague.get_player_traditional_standard_clutch(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric)
 LANGUAGE sql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH filtered_facts AS MATERIALIZED (
  SELECT f.*
  FROM euroleague.filtered_team_game_facts(
    p_competition, p_game_year, p_start_date, p_end_date,
    p_team_ids_csv, p_phase_csv, p_opp_ids_csv, p_home_away, p_outcome,
    p_opp_rank_side, p_opp_rank_n, p_opp_rank_metric,
    5, 'all', 300, false, p_min_gn, p_max_gn, p_last_n_games,
    NULL, NULL, NULL, NULL
  ) f
),
selected_games AS MATERIALIZED (
  SELECT DISTINCT game_id, team_id, team_name FROM filtered_facts
),
roster AS MATERIALIZED (
  SELECT sg.game_id, sg.team_id, sg.team_name,
         fr.player_id, fr.source_player_name,
         euroleague.person_display_name(p.display_name) AS player_name
  FROM selected_games sg
  JOIN euroleague.full_rosters fr
    ON fr.game_id = sg.game_id AND fr.team_id = sg.team_id
  JOIN euroleague.players p ON p.player_id = fr.player_id
  WHERE lower(p.provider_player_id) NOT IN ('team', 'total')
    AND lower(btrim(p.display_name)) NOT IN ('team', 'total')
),
exposure AS (
  SELECT r.game_id, r.team_id, r.player_id,
         coalesce(sum(ff.possessions) FILTER (
           WHERE r.source_player_name = ANY(ff.own_lineup)), 0)::numeric AS poss_on_floor,
         coalesce(sum(ff.seconds) FILTER (
           WHERE r.source_player_name = ANY(ff.own_lineup)), 0)::numeric / 60.0 AS minutes
  FROM roster r
  LEFT JOIN filtered_facts ff
    ON ff.game_id = r.game_id AND ff.team_id = r.team_id
   AND ff.type_lineup = 'offense'
  GROUP BY r.game_id, r.team_id, r.player_id
),
team_usage AS (
  SELECT game_id, team_id,
         sum(ts_possessions)::numeric AS team_ts_poss,
         sum(turnovers)::numeric AS team_tov,
         sum(possessions)::numeric AS team_poss
  FROM filtered_facts
  WHERE type_lineup = 'offense'
  GROUP BY game_id, team_id
),
player_games AS (
  SELECT r.game_id, r.team_id, r.player_id, r.team_name, r.player_name,
         e.poss_on_floor, e.minutes,
         -- D40: the game counts towards gp from floor presence, not credited
         -- possessions; the sums keep the rows they always had (in_sums).
         (e.minutes > 0 OR coalesce(c.floor_possessions, 0) > 0
          OR coalesce(c.pts + c.reb + c.ast + c.stl + c.blk + c.tov
                      + c.fg2a + c.fg3a + c.fta, 0) > 0) AS plays,
         coalesce(c.player_ts_poss, 0)::numeric AS player_ts_poss,
         coalesce(c.player_tov, 0)::numeric AS player_tov,
         CASE WHEN in_sums THEN coalesce(tu.team_ts_poss, 0) ELSE 0 END::numeric AS team_ts_poss,
         CASE WHEN in_sums THEN coalesce(tu.team_tov, 0) ELSE 0 END::numeric AS team_tov,
         CASE WHEN in_sums THEN coalesce(tu.team_poss, 0) ELSE 0 END::numeric AS team_poss,
         coalesce(c.pts, 0)::numeric AS pts,
         coalesce(c.reb, 0)::numeric AS reb,
         coalesce(c.oreb, 0)::numeric AS oreb,
         coalesce(c.dreb, 0)::numeric AS dreb,
         coalesce(c.ast, 0)::numeric AS ast,
         coalesce(c.stl, 0)::numeric AS stl,
         coalesce(c.blk, 0)::numeric AS blk,
         coalesce(c.tov, 0)::numeric AS tov,
         coalesce(c.fg2m, 0)::numeric AS fg2m,
         coalesce(c.fg2a, 0)::numeric AS fg2a,
         coalesce(c.fg3m, 0)::numeric AS fg3m,
         coalesce(c.fg3a, 0)::numeric AS fg3a,
         coalesce(c.ftm, 0)::numeric AS ftm,
         coalesce(c.fta, 0)::numeric AS fta
  FROM roster r
  JOIN exposure e USING (game_id, team_id, player_id)
  LEFT JOIN euroleague.default_clutch_player_totals_by_game c
    USING (game_id, team_id, player_id)
  LEFT JOIN team_usage tu USING (game_id, team_id)
  CROSS JOIN LATERAL (SELECT e.minutes > 0 OR e.poss_on_floor > 0
     OR coalesce(c.pts + c.reb + c.ast + c.stl + c.blk + c.tov
                 + c.fg2a + c.fg3a + c.fta, 0) > 0 AS in_sums) s
  WHERE s.in_sums OR coalesce(c.floor_possessions, 0) > 0
),
agg AS (
  SELECT team_id, player_id, min(team_name) AS team_name,
         min(player_name) AS player_name,
         count(DISTINCT game_id) FILTER (WHERE plays)::integer AS gp,
         sum(poss_on_floor)::numeric AS poss_on_floor, sum(minutes)::numeric AS minutes,
         sum(player_ts_poss)::numeric AS player_ts_poss,
         sum(player_tov)::numeric AS player_tov,
         sum(team_ts_poss)::numeric AS team_ts_poss,
         sum(team_tov)::numeric AS team_tov, sum(team_poss)::numeric AS team_poss,
         sum(pts)::numeric AS pts, sum(reb)::numeric AS reb,
         sum(oreb)::numeric AS oreb, sum(dreb)::numeric AS dreb,
         sum(ast)::numeric AS ast, sum(stl)::numeric AS stl,
         sum(blk)::numeric AS blk, sum(tov)::numeric AS tov,
         sum(fg2m)::numeric AS fg2m, sum(fg2a)::numeric AS fg2a,
         sum(fg3m)::numeric AS fg3m, sum(fg3a)::numeric AS fg3a,
         sum(ftm)::numeric AS ftm, sum(fta)::numeric AS fta
  FROM player_games GROUP BY team_id, player_id
  HAVING count(DISTINCT game_id) FILTER (WHERE plays) > 0
)
SELECT team_id, player_id, team_name, player_name AS "Player", gp,
       poss_on_floor, minutes, pts, reb, oreb, dreb, ast, stl, blk,
       NULL::numeric AS dfl, tov,
       fg2m + fg3m AS fgm, fg2a + fg3a AS fga,
       round(100 * (fg2m + fg3m) / nullif(fg2a + fg3a, 0), 1) AS fg_pct,
       fg3m AS "3pm", fg3a AS "3pa",
       round(100 * fg3m / nullif(fg3a, 0), 1) AS tp_pct,
       ftm, fta, round(100 * ftm / nullif(fta, 0), 1) AS ft_pct,
       round(100 * (fg2m + 1.5 * fg3m) / nullif(fg2a + fg3a, 0), 1) AS efg,
       round(100 * pts / nullif(2 * player_ts_poss, 0), 1) AS ts,
       round(100 * (player_ts_poss + player_tov) * team_poss
             / nullif((team_ts_poss + team_tov) * poss_on_floor, 0), 1) AS usg_pct
FROM agg
$function$;
REVOKE ALL ON FUNCTION euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer) TO app_readonly;

DROP FUNCTION IF EXISTS euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer);
CREATE OR REPLACE FUNCTION euroleague.get_player_traditional_custom_clutch(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_max_margin integer DEFAULT NULL::integer, p_margin_status text DEFAULT NULL::text, p_max_time_remaining integer DEFAULT NULL::integer, p_ot_margin_filter boolean DEFAULT false, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, player_id bigint, team_name text, "Player" text, gp integer, poss_on_floor numeric, minutes numeric, pts numeric, reb numeric, oreb numeric, dreb numeric, ast numeric, stl numeric, blk numeric, dfl numeric, tov numeric, fgm numeric, fga numeric, fg_pct numeric, "3pm" numeric, "3pa" numeric, tp_pct numeric, ftm numeric, fta numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric)
 LANGUAGE plpgsql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
 SET jit TO 'off'
AS $function$
#variable_conflict use_column
BEGIN
RETURN QUERY
WITH normalized AS (
  SELECT coalesce(nullif(btrim(p_competition),''),'E') competition,
    CASE WHEN nullif(btrim(p_team_ids_csv),'') IS NULL THEN NULL::bigint[] ELSE string_to_array(regexp_replace(p_team_ids_csv,'\s+','','g'),',')::bigint[] END team_ids,
    CASE WHEN nullif(btrim(p_phase_csv),'') IS NULL THEN NULL::text[] ELSE string_to_array(p_phase_csv,',') END phases,
    CASE WHEN nullif(btrim(p_opp_ids_csv),'') IS NULL THEN NULL::bigint[] ELSE string_to_array(regexp_replace(p_opp_ids_csv,'\s+','','g'),',')::bigint[] END opp_ids,
    coalesce(nullif(btrim(p_home_away),''),'all') home_away,
    coalesce(nullif(btrim(p_outcome),''),'all') outcome,
    nullif(btrim(p_opp_rank_side),'') rank_side,
    coalesce(nullif(btrim(p_opp_rank_metric),''),'net') rank_metric
),
schedule_ranked AS (
  SELECT fs.*,row_number() OVER(PARTITION BY fs.team_id ORDER BY fs.game_date DESC,fs.game_id DESC) team_game_rank
  FROM euroleague.final_schedule_mv fs CROSS JOIN normalized n
  WHERE fs.competition=n.competition AND fs.game_year=p_game_year
),
opponent_ranks AS (
  SELECT r.team_id,r.off_rank,r.def_rank,r.net_rank,count(*) OVER() team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN normalized n
  WHERE r.competition=n.competition AND r.game_year=p_game_year
),
games_filtered AS MATERIALIZED (
  SELECT sr.game_id,sr.team_id,sr.team_name
  FROM schedule_ranked sr CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id=sr.opp_team_id
  WHERE (p_start_date IS NULL OR sr.game_date>=p_start_date)
    AND (p_end_date IS NULL OR sr.game_date<=p_end_date)
    AND (n.team_ids IS NULL OR sr.team_id=ANY(n.team_ids))
    AND (n.phases IS NULL OR sr.phase=ANY(n.phases))
    AND (n.opp_ids IS NULL OR sr.opp_team_id=ANY(n.opp_ids))
    AND (n.home_away='all' OR (n.home_away='home' AND sr.is_home) OR (n.home_away='away' AND NOT sr.is_home))
    AND (n.outcome='all' OR (n.outcome='win' AND sr.has_won) OR (n.outcome='loss' AND NOT sr.has_won))
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR (n.rank_side='top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank WHEN 'def' THEN r.def_rank ELSE r.net_rank END<=p_opp_rank_n)
      OR (n.rank_side='bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank WHEN 'def' THEN r.def_rank ELSE r.net_rank END>r.team_count-p_opp_rank_n))
    AND (p_min_gn IS NULL OR sr.round_number>=p_min_gn)
    AND (p_max_gn IS NULL OR sr.round_number<=p_max_gn)
    AND (p_last_n_games IS NULL OR sr.team_game_rank<=p_last_n_games)
),
acts AS MATERIALIZED (
  SELECT a.game_id,a.team_id,a.own_lineup,a.segment_id,a.source_event_order,
    a.event_elapsed_seconds,a.type_lineup,a.possession_flag,a.action_player_id,
    a.points,a.play_type,a.turnovers,a.fgm,a.fga,a.fg3_made,a.fg3_att,
    a.ft_attempts,a.ts_possessions,a.credit_own_lineup
  FROM euroleague.player_stats_action_context a
  JOIN games_filtered gf USING(game_id,team_id)
  WHERE NOT a.is_overtime
    AND (p_max_time_remaining IS NULL
         OR a.regulation_seconds_remaining<=p_max_time_remaining)
    AND (p_max_margin IS NULL OR a.pre_abs_margin<=p_max_margin)
    AND (coalesce(nullif(btrim(p_margin_status),''),'all')='all'
      OR (p_margin_status='leading' AND a.pre_status>0)
      OR (p_margin_status='trailing' AND a.pre_status<0)
      OR (p_margin_status='tied' AND a.pre_status=0))
  UNION ALL
  SELECT a.game_id,a.team_id,a.own_lineup,a.segment_id,a.source_event_order,
    a.event_elapsed_seconds,a.type_lineup,a.possession_flag,a.action_player_id,
    a.points,a.play_type,a.turnovers,a.fgm,a.fga,a.fg3_made,a.fg3_att,
    a.ft_attempts,a.ts_possessions,a.credit_own_lineup
  FROM euroleague.player_stats_action_context a
  JOIN games_filtered gf USING(game_id,team_id)
  WHERE a.is_overtime
    AND (NOT coalesce(p_ot_margin_filter,false) OR (
      (p_max_margin IS NULL OR a.pre_abs_margin<=p_max_margin)
      AND (coalesce(nullif(btrim(p_margin_status),''),'all')='all'
        OR (p_margin_status='leading' AND a.pre_status>0)
        OR (p_margin_status='trailing' AND a.pre_status<0)
        OR (p_margin_status='tied' AND a.pre_status=0))))
),
observed_lineups AS (
  SELECT game_id,team_id,own_lineup FROM acts WHERE own_lineup IS NOT NULL
  UNION SELECT game_id,team_id,credit_own_lineup FROM acts WHERE credit_own_lineup IS NOT NULL
),
lineup_identities AS (
  SELECT DISTINCT ol.game_id,ol.team_id,ol.own_lineup,l.player_ids
  FROM observed_lineups ol
  JOIN euroleague.lineup_totals_by_game l
    ON l.game_id=ol.game_id
   AND l.team_id=ol.team_id
   AND l.own_lineup=ol.own_lineup
   AND l.type_lineup='offense'
),
lineup_map AS MATERIALIZED (
  SELECT li.game_id,li.team_id,li.own_lineup,u.player_id
  FROM lineup_identities li
  CROSS JOIN LATERAL unnest(li.player_ids) u(player_id)
),
poss_end AS MATERIALIZED (
  SELECT DISTINCT game_id,team_id,own_lineup,credit_own_lineup,source_event_order poss_end_id
  FROM acts WHERE type_lineup='offense' AND possession_flag=1 AND own_lineup IS NOT NULL
),
player_usage AS MATERIALIZED (
  -- Migration 062: games played follow the floor lineup, possessions on
  -- the floor the credited one.
  SELECT player_id,team_id,coalesce(g.gp,0)::integer gp,coalesce(p.poss_on_floor,0)::numeric poss_on_floor
  FROM (SELECT lm.player_id,pe.team_id,count(DISTINCT pe.game_id)::integer gp
          FROM poss_end pe JOIN lineup_map lm USING(game_id,team_id,own_lineup)
         GROUP BY lm.player_id,pe.team_id) g
  FULL JOIN (SELECT lm.player_id,pe.team_id,
                    count(DISTINCT (pe.game_id,pe.team_id,pe.poss_end_id))::numeric poss_on_floor
               FROM poss_end pe JOIN lineup_map lm
                 ON lm.game_id=pe.game_id AND lm.team_id=pe.team_id AND lm.own_lineup=pe.credit_own_lineup
              GROUP BY lm.player_id,pe.team_id) p USING (player_id,team_id)
),
team_possession_totals AS MATERIALIZED (
  SELECT team_id,count(DISTINCT (game_id,team_id,poss_end_id))::numeric team_poss
  FROM poss_end GROUP BY team_id
),
seg_times AS MATERIALIZED (
  SELECT game_id,team_id,own_lineup,segment_id,
    greatest(max(event_elapsed_seconds)-min(event_elapsed_seconds),0)::numeric seg_seconds
  FROM acts WHERE own_lineup IS NOT NULL AND segment_id IS NOT NULL AND event_elapsed_seconds IS NOT NULL
  GROUP BY game_id,team_id,own_lineup,segment_id
),
player_minutes AS MATERIALIZED (
  SELECT lm.player_id,st.team_id,round(sum(st.seg_seconds)::numeric/60.0,1) minutes
  FROM seg_times st JOIN lineup_map lm USING(game_id,team_id,own_lineup)
  GROUP BY lm.player_id,st.team_id
),
stats AS MATERIALIZED (
  SELECT a.action_player_id player_id,a.team_id,
    sum(CASE WHEN a.type_lineup='offense' THEN a.points ELSE 0 END)::numeric pts,
    sum(CASE WHEN a.play_type='O' AND a.type_lineup='offense' THEN 1 ELSE 0 END
      + CASE WHEN a.play_type='D' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric reb,
    sum(CASE WHEN a.play_type='O' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric oreb,
    sum(CASE WHEN a.play_type='D' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric dreb,
    sum(CASE WHEN a.play_type='AS' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric ast,
    sum(CASE WHEN a.play_type='ST' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric stl,
    sum(CASE WHEN a.play_type='FV' AND a.type_lineup='defense' THEN 1 ELSE 0 END)::numeric blk,
    sum(CASE WHEN a.type_lineup='offense' THEN a.turnovers ELSE 0 END)::numeric tov,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fgm ELSE 0 END)::numeric fgm,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fga ELSE 0 END)::numeric fga,
    sum(CASE WHEN a.type_lineup='offense' THEN a.fg3_made ELSE 0 END)::numeric "3pm",
    sum(CASE WHEN a.type_lineup='offense' THEN a.fg3_att ELSE 0 END)::numeric "3pa",
    sum(CASE WHEN a.play_type='FTM' AND a.type_lineup='offense' THEN 1 ELSE 0 END)::numeric ftm,
    sum(CASE WHEN a.type_lineup='offense' THEN a.ft_attempts ELSE 0 END)::numeric fta,
    sum(CASE WHEN a.type_lineup='offense' THEN a.ts_possessions ELSE 0 END)::numeric ts_poss_count
  -- Match the Israeli function: type_lineup already selects the actor's team
  -- perspective. names_df removes the zero-valued opposite-perspective row.
  -- A roster join here forces millions of redundant action/roster comparisons.
  FROM acts a
  WHERE a.action_player_id IS NOT NULL
  GROUP BY a.action_player_id,a.team_id
),
team_usage_totals AS MATERIALIZED (
  SELECT team_id,sum(ts_possessions)::numeric team_ts_poss_count,
    sum(turnovers)::numeric team_tov
  FROM acts WHERE type_lineup='offense' GROUP BY team_id
),
names_df AS MATERIALIZED (
  SELECT fr.player_id,fr.team_id,min(gf.team_name) team_name,
    min(euroleague.person_display_name(p.display_name)) player_name
  FROM games_filtered gf JOIN euroleague.full_rosters fr USING(game_id,team_id)
  JOIN euroleague.players p USING(player_id)
  WHERE lower(p.provider_player_id) NOT IN ('team','total')
  GROUP BY fr.player_id,fr.team_id
),
final_rows AS (
  SELECT s.team_id,s.player_id,nd.team_name,nd.player_name,coalesce(pu.gp,0)::integer gp,
    coalesce(pu.poss_on_floor,0)::numeric poss_on_floor,coalesce(pm.minutes,0)::numeric minutes,
    s.pts,s.reb,s.oreb,s.dreb,s.ast,s.stl,s.blk,NULL::numeric dfl,s.tov,s.fgm,s.fga,
    CASE WHEN s.fga>0 THEN round(100*s.fgm/s.fga,1) END fg_pct,
    s."3pm",s."3pa",CASE WHEN s."3pa">0 THEN round(100*s."3pm"/s."3pa",1) END tp_pct,
    s.ftm,s.fta,CASE WHEN s.fta>0 THEN round(100*s.ftm/s.fta,1) END ft_pct,
    CASE WHEN s.fga>0 THEN round(100*(s.fgm+0.5*s."3pm")/s.fga,1) END efg,
    CASE WHEN s.ts_poss_count>0 THEN round(100*s.pts/(2*s.ts_poss_count),1) END ts,
    CASE WHEN (s.ts_poss_count+s.tov)>0 AND (tut.team_ts_poss_count+tut.team_tov)>0
      AND coalesce(pu.poss_on_floor,0)>0 AND coalesce(tpt.team_poss,0)>0
      THEN round(100*(s.ts_poss_count+s.tov)*tpt.team_poss/
        nullif((tut.team_ts_poss_count+tut.team_tov)*pu.poss_on_floor,0),1) END usg_pct
  FROM stats s LEFT JOIN team_usage_totals tut USING(team_id)
  LEFT JOIN player_usage pu USING(player_id,team_id)
  LEFT JOIN team_possession_totals tpt USING(team_id)
  LEFT JOIN player_minutes pm USING(player_id,team_id)
  LEFT JOIN names_df nd USING(player_id,team_id)
)
SELECT team_id,player_id,team_name,player_name "Player",gp,poss_on_floor,minutes,
 pts,reb,oreb,dreb,ast,stl,blk,dfl,tov,fgm,fga,fg_pct,"3pm","3pa",tp_pct,
 ftm,fta,ft_pct,efg,ts,usg_pct
FROM final_rows
WHERE player_name IS NOT NULL AND player_name<>'' AND team_name IS NOT NULL AND team_name<>''
  AND (gp>0 OR poss_on_floor>0 OR minutes>0);
END;
$function$;
REVOKE ALL ON FUNCTION euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer) TO app_readonly;

DROP VIEW IF EXISTS euroleague.player_stats_action_context;
CREATE VIEW euroleague.player_stats_action_context AS
 SELECT game_id, team_id, own_lineup, segment_id, source_event_order, event_elapsed_seconds,
    type_lineup, possession_flag, action_player_id, points, play_type, turnovers, fgm, fga,
    fg3_made, fg3_att, ft_attempts, ts_possessions, is_overtime, regulation_seconds_remaining,
    pre_margin, pre_abs_margin, pre_status, credit_own_lineup
   FROM euroleague.player_stats_actions_by_game;
DROP TABLE IF EXISTS euroleague.player_rating_actions;

DROP MATERIALIZED VIEW IF EXISTS euroleague.player_traditional_stats_mv;
CREATE MATERIALIZED VIEW euroleague.player_traditional_stats_mv AS
 WITH exposure_usage AS (
         SELECT pf.game_id,
            pf.team_id,
            pf.player_id,
            sum(pf.total_poss) FILTER (WHERE pf.is_on_key = 1)::bigint AS poss_on_floor,
            sum(pf.minutes) FILTER (WHERE pf.is_on_key = 1) AS minutes,
            sum(pf.player_ts_poss_count) AS player_ts_poss,
            sum(pf.player_tov_count) AS player_tov
           FROM euroleague.player_four_factors_by_game pf
          WHERE pf.type_lineup = 'offense'::text
          GROUP BY pf.game_id, pf.team_id, pf.player_id
        ), team_usage AS (
         SELECT tf.game_id,
            tf.team_id,
            sum(tf.off_ts_poss) AS team_ts_poss,
            sum(tf.off_tov) AS team_tov,
            sum(tf.off_poss) AS team_poss
           FROM euroleague.team_four_factors_by_game tf
          GROUP BY tf.game_id, tf.team_id
        ), player_games AS (
         SELECT s.competition,
            s.season AS game_year,
            fr.game_id,
            fr.team_id,
            fr.player_id,
            t.display_name AS team_name,
            euroleague.person_display_name(p.display_name) AS player_name,
            COALESCE(eu.poss_on_floor, 0::bigint) AS poss_on_floor,
            COALESCE(eu.minutes, fr.minutes_seconds::numeric / 60.0, 0::numeric) AS minutes,
            COALESCE(eu.player_ts_poss, 0::numeric) AS player_ts_poss,
            COALESCE(eu.player_tov, 0::numeric) AS player_tov,
            COALESCE(tu.team_ts_poss, 0::numeric) AS team_ts_poss,
            COALESCE(tu.team_tov, 0::numeric) AS team_tov,
            COALESCE(tu.team_poss, 0::numeric) AS team_poss,
            COALESCE((fr.boxscore_stats ->> 'Points'::text)::numeric, 0::numeric) AS pts,
            COALESCE((fr.boxscore_stats ->> 'TotalRebounds'::text)::numeric, 0::numeric) AS reb,
            COALESCE((fr.boxscore_stats ->> 'OffensiveRebounds'::text)::numeric, 0::numeric) AS oreb,
            COALESCE((fr.boxscore_stats ->> 'DefensiveRebounds'::text)::numeric, 0::numeric) AS dreb,
            COALESCE((fr.boxscore_stats ->> 'Assistances'::text)::numeric, 0::numeric) AS ast,
            COALESCE((fr.boxscore_stats ->> 'Steals'::text)::numeric, 0::numeric) AS stl,
            COALESCE((fr.boxscore_stats ->> 'BlocksFavour'::text)::numeric, 0::numeric) AS blk,
            COALESCE((fr.boxscore_stats ->> 'Turnovers'::text)::numeric, 0::numeric) AS tov,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsMade2'::text)::numeric, 0::numeric) AS fg2m,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsAttempted2'::text)::numeric, 0::numeric) AS fg2a,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsMade3'::text)::numeric, 0::numeric) AS fg3m,
            COALESCE((fr.boxscore_stats ->> 'FieldGoalsAttempted3'::text)::numeric, 0::numeric) AS fg3a,
            COALESCE((fr.boxscore_stats ->> 'FreeThrowsMade'::text)::numeric, 0::numeric) AS ftm,
            COALESCE((fr.boxscore_stats ->> 'FreeThrowsAttempted'::text)::numeric, 0::numeric) AS fta
           FROM euroleague.full_rosters fr
             JOIN euroleague.schedule s ON s.game_id = fr.game_id
             JOIN euroleague.teams t ON t.team_id = fr.team_id
             JOIN euroleague.players p ON p.player_id = fr.player_id
             LEFT JOIN exposure_usage eu ON eu.game_id = fr.game_id AND eu.team_id = fr.team_id AND eu.player_id = fr.player_id
             LEFT JOIN team_usage tu ON tu.game_id = fr.game_id AND tu.team_id = fr.team_id
          WHERE (lower(p.provider_player_id) <> ALL (ARRAY['team'::text, 'total'::text])) AND (lower(btrim(p.display_name)) <> ALL (ARRAY['team'::text, 'total'::text]))
        ), agg AS (
         SELECT player_games.competition,
            player_games.game_year,
            player_games.team_id,
            player_games.player_id,
            min(player_games.team_name) AS team_name,
            min(player_games.player_name) AS player_name,
            count(*) FILTER (WHERE player_games.minutes > 0::numeric)::integer AS gp,
            sum(player_games.poss_on_floor) AS poss_on_floor,
            sum(player_games.minutes) AS minutes,
            sum(player_games.player_ts_poss) AS player_ts_poss,
            sum(player_games.player_tov) AS player_tov,
            sum(player_games.team_ts_poss) AS team_ts_poss,
            sum(player_games.team_tov) AS team_tov,
            sum(player_games.team_poss) AS team_poss,
            sum(player_games.pts) AS pts,
            sum(player_games.reb) AS reb,
            sum(player_games.oreb) AS oreb,
            sum(player_games.dreb) AS dreb,
            sum(player_games.ast) AS ast,
            sum(player_games.stl) AS stl,
            sum(player_games.blk) AS blk,
            sum(player_games.tov) AS tov,
            sum(player_games.fg2m) AS fg2m,
            sum(player_games.fg2a) AS fg2a,
            sum(player_games.fg3m) AS fg3m,
            sum(player_games.fg3a) AS fg3a,
            sum(player_games.ftm) AS ftm,
            sum(player_games.fta) AS fta
           FROM player_games
          GROUP BY player_games.competition, player_games.game_year, player_games.team_id, player_games.player_id
        )
 SELECT competition,
    game_year,
    team_id,
    player_id,
    team_name,
    player_name AS "Player",
    gp,
    poss_on_floor,
    minutes,
    pts,
    reb,
    oreb,
    dreb,
    ast,
    stl,
    blk,
    NULL::numeric AS dfl,
    tov,
    fg2m + fg3m AS fgm,
    fg2a + fg3a AS fga,
    round(100::numeric * (fg2m + fg3m) / NULLIF(fg2a + fg3a, 0::numeric), 1) AS fg_pct,
    fg3m AS "3pm",
    fg3a AS "3pa",
    round(100::numeric * fg3m / NULLIF(fg3a, 0::numeric), 1) AS tp_pct,
    ftm,
    fta,
    round(100::numeric * ftm / NULLIF(fta, 0::numeric), 1) AS ft_pct,
    round(100::numeric * (fg2m + 1.5 * fg3m) / NULLIF(fg2a + fg3a, 0::numeric), 1) AS efg,
    round(100::numeric * pts / NULLIF(2::numeric * player_ts_poss, 0::numeric), 1) AS ts,
    round(100::numeric * (player_ts_poss + player_tov) * team_poss / NULLIF((team_ts_poss + team_tov) * poss_on_floor, 0::numeric), 1) AS usg_pct
   FROM agg
  WHERE gp > 0;
CREATE UNIQUE INDEX euroleague_player_traditional_stats_mv_pk ON euroleague.player_traditional_stats_mv USING btree (competition, game_year, team_id, player_id);
CREATE INDEX euroleague_player_traditional_stats_mv_team_idx ON euroleague.player_traditional_stats_mv USING btree (competition, game_year, team_id);
GRANT SELECT ON euroleague.player_traditional_stats_mv TO app_readonly;
