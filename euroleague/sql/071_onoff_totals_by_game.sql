-- 071_onoff_totals_by_game.sql
--
-- EUROLEAGUE SHADOW SCHEMA.
-- Player On/Off counts per game, without the starters split.
--
-- player_four_factors_by_game holds a row per starters combination (about 10x the
-- rows). The filtered On/Off readers (onoff_compute, four_factors_dashboard_compute)
-- sum this table unless a starters filter is set. Both tables are written by
-- refresh_player_four_factors_by_game_for_games. scripts/apply_onoff_totals.R.
-- postgres_backend.py must know the table before this file is applied, or every
-- publication is refused. Rollback: 071_onoff_totals_by_game_before.sql.

CREATE TABLE IF NOT EXISTS euroleague.player_onoff_totals_by_game (
  player_id bigint NOT NULL, team_id bigint NOT NULL, game_id bigint NOT NULL,
  game_year smallint NOT NULL, is_on_key smallint NOT NULL,
  type_lineup text NOT NULL, total_points numeric, total_poss bigint,
  ts_poss_count bigint, oreb_count bigint, oreb_opportunities bigint,
  tov_count bigint, steal_count bigint, deflection_count bigint,
  total_ft_attempts bigint, total_fga bigint, total_fgm bigint,
  total_fg3_made bigint, player_ts_poss_count bigint, player_tov_count bigint,
  minutes numeric(12,3), fg2_made integer, fg2_att integer, fg3_made integer,
  fg3_att integer, layup_made integer, layup_att integer, dunk_made integer,
  dunk_att integer, c3_made integer, c3_att integer, c3_known_att integer,
  onoff_minutes numeric(12,3),
  PRIMARY KEY (game_id, team_id, player_id, is_on_key, type_lineup)
);

CREATE OR REPLACE FUNCTION euroleague.refresh_player_onoff_totals_by_game_for_games(game_ids bigint[])
RETURNS bigint
LANGUAGE plpgsql
AS $function$
DECLARE
  inserted_count bigint := 0;
  every_game boolean := game_ids IS NULL OR array_length(game_ids, 1) IS NULL;
BEGIN
  DELETE FROM euroleague.player_onoff_totals_by_game t
   WHERE every_game OR t.game_id = ANY(game_ids);

  INSERT INTO euroleague.player_onoff_totals_by_game (
    player_id, team_id, game_id, game_year, is_on_key, type_lineup, total_points,
    total_poss, ts_poss_count, oreb_count, oreb_opportunities, tov_count,
    steal_count, deflection_count, total_ft_attempts, total_fga, total_fgm,
    total_fg3_made, player_ts_poss_count, player_tov_count, minutes, fg2_made,
    fg2_att, fg3_made, fg3_att, layup_made, layup_att, dunk_made, dunk_att,
    c3_made, c3_att, c3_known_att, onoff_minutes
  )
  SELECT
    p.player_id, p.team_id, p.game_id, p.game_year, p.is_on_key, p.type_lineup,
    sum(p.total_points), sum(p.total_poss), sum(p.ts_poss_count),
    sum(p.oreb_count), sum(p.oreb_opportunities), sum(p.tov_count),
    sum(p.steal_count), sum(p.deflection_count), sum(p.total_ft_attempts),
    sum(p.total_fga), sum(p.total_fgm), sum(p.total_fg3_made),
    sum(p.player_ts_poss_count), sum(p.player_tov_count), sum(p.minutes),
    sum(p.fg2_made), sum(p.fg2_att), sum(p.fg3_made), sum(p.fg3_att),
    sum(p.layup_made), sum(p.layup_att), sum(p.dunk_made), sum(p.dunk_att),
    sum(p.c3_made), sum(p.c3_att), sum(p.c3_known_att), sum(p.onoff_minutes)
    FROM euroleague.player_four_factors_by_game p
   WHERE every_game OR p.game_id = ANY(game_ids)
   GROUP BY p.player_id, p.team_id, p.game_id, p.game_year, p.is_on_key, p.type_lineup;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.refresh_player_four_factors_by_game_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  inserted_count bigint := 0;
BEGIN
  IF game_ids IS NULL OR array_length(game_ids, 1) IS NULL THEN
    DELETE FROM euroleague.player_four_factors_by_game;
  ELSE
    DELETE FROM euroleague.player_four_factors_by_game
     WHERE game_id = ANY(game_ids);
  END IF;

  INSERT INTO euroleague.player_four_factors_by_game (
    game_id, team_id, player_id, is_on_key, type_lineup,
    game_year, num_starters, own_starters, opp_starters,
    total_points, total_poss, ts_poss_count, oreb_count,
    oreb_opportunities, tov_count, steal_count, total_ft_attempts,
    total_fga, total_fgm, total_fg3_made,
    player_ts_poss_count, player_tov_count, minutes,
    fg2_made, fg2_att, fg3_made, fg3_att,
    layup_made, layup_att, dunk_made, dunk_att, onoff_minutes,
    deflection_count, c3_made, c3_att, c3_known_att,
    load_run_id, derivation_version
  )
  WITH real_roster AS (
    SELECT fr.game_id, fr.team_id, fr.player_id, fr.source_player_name
      FROM euroleague.full_rosters fr
      JOIN euroleague.players p ON p.player_id = fr.player_id
     WHERE (game_ids IS NULL OR fr.game_id = ANY(game_ids))
       AND lower(p.provider_player_id) NOT IN ('team', 'total')
       AND lower(btrim(p.display_name)) NOT IN ('team', 'total')
  ),
  player_minutes AS MATERIALIZED (
    SELECT
      ms.game_id,
      ms.team_id,
      rr.player_id,
      CASE WHEN rr.source_player_name = ANY(ms.own_lineup)
           THEN 1 ELSE 0 END::smallint AS is_on_key,
      ms.own_starters,
      ms.opp_starters,
      round(sum(ms.segment_seconds) / 60.0, 3) AS minutes
    FROM euroleague.matchup_segments_actions ms
    JOIN real_roster rr
      ON rr.game_id = ms.game_id AND rr.team_id = ms.team_id
   WHERE game_ids IS NULL OR ms.game_id = ANY(game_ids)
   GROUP BY ms.game_id, ms.team_id, rr.player_id,
            CASE WHEN rr.source_player_name = ANY(ms.own_lineup)
                 THEN 1 ELSE 0 END,
            ms.own_starters, ms.opp_starters
  ),
  complete_grid AS (
    SELECT pm.game_id, pm.team_id, pm.player_id, pm.is_on_key,
           pm.own_starters, pm.opp_starters, pm.minutes,
           side.type_lineup
      FROM player_minutes pm
      CROSS JOIN (
        VALUES ('offense'::text), ('defense'::text)
      ) AS side(type_lineup)
  ),
  counts AS MATERIALIZED (
    SELECT
      atc.game_id,
      atc.team_id,
      rr.player_id,
      CASE WHEN rr.source_player_name = ANY(atc.credit_own_lineup)
           THEN 1 ELSE 0 END::smallint AS is_on_key,
      atc.type_lineup,
      atc.credit_own_starters AS own_starters,
      atc.credit_opp_starters AS opp_starters,
      sum(atc.points)::numeric AS total_points,
      sum(atc.possession_flag)::bigint AS total_poss,
      sum(atc.ts_possessions)::bigint AS ts_poss_count,
      sum(atc.orebounds)::bigint AS oreb_count,
      sum(atc.oreb_opportunities)::bigint AS oreb_opportunities,
      sum(atc.turnovers)::bigint AS tov_count,
      sum(atc.steals)::bigint AS steal_count,
      sum(atc.ft_attempts)::bigint AS total_ft_attempts,
      sum(atc.fga)::bigint AS total_fga,
      sum(atc.fgm)::bigint AS total_fgm,
      sum(atc.fg3_made)::bigint AS total_fg3_made,
      sum(CASE WHEN atc.type_lineup = 'offense'
                AND atc.action_player_id = rr.player_id
               THEN atc.ts_possessions ELSE 0 END)::bigint
        AS player_ts_poss_count,
      sum(CASE WHEN atc.type_lineup = 'offense'
                AND atc.action_player_id = rr.player_id
               THEN atc.turnovers ELSE 0 END)::bigint
        AS player_tov_count,
      sum(atc.fg2_made)::integer AS fg2_made,
      sum(atc.fg2_att)::integer AS fg2_att,
      sum(atc.fg3_made)::integer AS fg3_made,
      sum(atc.fg3_att)::integer AS fg3_att,
      sum(atc.layup_made)::integer AS layup_made,
      sum(atc.layup_att)::integer AS layup_att,
      sum(atc.dunk_made)::integer AS dunk_made,
      sum(atc.dunk_att)::integer AS dunk_att
    FROM euroleague.action_team_context_actions atc
    JOIN real_roster rr
      ON rr.game_id = atc.game_id AND rr.team_id = atc.team_id
   WHERE (game_ids IS NULL OR atc.game_id = ANY(game_ids))
     AND atc.type_lineup IS NOT NULL
   GROUP BY atc.game_id, atc.team_id, rr.player_id,
            CASE WHEN rr.source_player_name = ANY(atc.credit_own_lineup)
                 THEN 1 ELSE 0 END,
            atc.type_lineup, atc.credit_own_starters, atc.credit_opp_starters
  )
  SELECT
    cg.game_id,
    cg.team_id,
    cg.player_id,
    cg.is_on_key,
    cg.type_lineup,
    s.season AS game_year,
    cg.own_starters AS num_starters,
    cg.own_starters,
    cg.opp_starters,
    coalesce(c.total_points, 0)::numeric,
    coalesce(c.total_poss, 0)::bigint,
    coalesce(c.ts_poss_count, 0)::bigint,
    coalesce(c.oreb_count, 0)::bigint,
    coalesce(c.oreb_opportunities, 0)::bigint,
    coalesce(c.tov_count, 0)::bigint,
    coalesce(c.steal_count, 0)::bigint,
    coalesce(c.total_ft_attempts, 0)::bigint,
    coalesce(c.total_fga, 0)::bigint,
    coalesce(c.total_fgm, 0)::bigint,
    coalesce(c.total_fg3_made, 0)::bigint,
    coalesce(c.player_ts_poss_count, 0)::bigint,
    coalesce(c.player_tov_count, 0)::bigint,
    CASE WHEN cg.type_lineup = 'offense'
         THEN coalesce(cg.minutes, 0) ELSE 0 END::numeric,
    coalesce(c.fg2_made, 0)::integer,
    coalesce(c.fg2_att, 0)::integer,
    coalesce(c.fg3_made, 0)::integer,
    coalesce(c.fg3_att, 0)::integer,
    coalesce(c.layup_made, 0)::integer,
    coalesce(c.layup_att, 0)::integer,
    coalesce(c.dunk_made, 0)::integer,
    coalesce(c.dunk_att, 0)::integer,
    CASE WHEN cg.type_lineup = 'offense'
         THEN coalesce(cg.minutes, 0) ELSE 0 END::numeric,
    0, 0, 0, 0,
    s.last_seen_load_run_id,
    'actions-v1'
  FROM complete_grid cg
  JOIN euroleague.schedule s ON s.game_id = cg.game_id
  LEFT JOIN counts c
    ON c.game_id = cg.game_id
   AND c.team_id = cg.team_id
   AND c.player_id = cg.player_id
   AND c.is_on_key = cg.is_on_key
   AND c.type_lineup = cg.type_lineup
   AND c.own_starters = cg.own_starters
   AND c.opp_starters = cg.opp_starters;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;

  -- The starters-free totals the filtered On/Off readers sum. Refreshed here, so
  -- every caller (loads and repair scripts) keeps the two tables in step.
  PERFORM euroleague.refresh_player_onoff_totals_by_game_for_games(game_ids);
  RETURN inserted_count;
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.onoff_compute(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer, p_num_starters_off_min integer DEFAULT NULL::integer, p_num_starters_off_max integer DEFAULT NULL::integer, p_num_starters_def_min integer DEFAULT NULL::integer, p_num_starters_def_max integer DEFAULT NULL::integer, p_min_net numeric DEFAULT NULL::numeric, p_min_all integer DEFAULT 0, p_min_on integer DEFAULT 0)
 RETURNS TABLE("Team" text, "First Name" text, "Last Name" text, "Net RTG Diff" numeric, "Off ON Diff" numeric, "Def ON Diff" numeric, "Off ON PPP" numeric, "Def ON PPP" numeric, "On Net RTG" numeric, "Off OFF PPP" numeric, "Def OFF PPP" numeric, "Off Net RTG" numeric, "ON Poss" numeric, "OFF Poss" numeric, minutes numeric, pr_net double precision, pr_off_on double precision, pr_off_off double precision, pr_def_on_inv double precision, pr_def_off_inv double precision, pr_off_on_d double precision, pr_def_on_d double precision, pr_def_on_d_inv double precision, pr_on_net double precision, pr_off_net double precision, player_id bigint, team_id bigint, off_on_fg2_made bigint, off_on_fg2_att bigint, off_on_fg3_made bigint, off_on_fg3_att bigint, off_off_fg2_made bigint, off_off_fg2_att bigint, off_off_fg3_made bigint, off_off_fg3_att bigint, def_on_fg2_made bigint, def_on_fg2_att bigint, def_on_fg3_made bigint, def_on_fg3_att bigint, def_off_fg2_made bigint, def_off_fg2_att bigint, def_off_fg3_made bigint, def_off_fg3_att bigint)
 LANGUAGE plpgsql
 STABLE
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
DECLARE
  v_competition   text;
  v_team_ids      bigint[];
  v_opp_ids       bigint[];
  v_phases        text[];
  v_home_away     text;
  v_outcome       text;
  v_rank_side     text;
  v_rank_metric   text;
BEGIN
  v_competition := COALESCE(NULLIF(btrim(p_competition), ''), 'E');
  v_home_away   := COALESCE(NULLIF(btrim(p_home_away), ''), 'all');
  v_outcome     := COALESCE(NULLIF(btrim(p_outcome), ''), 'all');
  v_rank_side   := NULLIF(btrim(p_opp_rank_side), '');
  v_rank_metric := COALESCE(NULLIF(btrim(p_opp_rank_metric), ''), 'net');

  IF p_team_ids_csv IS NOT NULL AND length(btrim(p_team_ids_csv)) > 0 THEN
    v_team_ids := ARRAY(
      SELECT DISTINCT x::bigint
      FROM unnest(string_to_array(regexp_replace(p_team_ids_csv, '\s+', '', 'g'), ',')) x
      WHERE x <> '' ORDER BY 1);
  END IF;

  IF p_opp_ids_csv IS NOT NULL AND length(btrim(p_opp_ids_csv)) > 0 THEN
    v_opp_ids := ARRAY(
      SELECT DISTINCT x::bigint
      FROM unnest(string_to_array(regexp_replace(p_opp_ids_csv, '\s+', '', 'g'), ',')) x
      WHERE x <> '' ORDER BY 1);
  END IF;

  IF p_phase_csv IS NOT NULL AND length(btrim(p_phase_csv)) > 0 THEN
    v_phases := ARRAY(
      SELECT DISTINCT btrim(x)
      FROM unnest(string_to_array(p_phase_csv, ',')) x
      WHERE btrim(x) <> '' ORDER BY 1);
  END IF;

  RETURN QUERY
  WITH schedule_ranked AS (
    -- Windowed last-N per team within the season (never a correlated subquery).
    SELECT
      fs.game_id, fs.team_id, fs.opp_team_id, fs.is_home, fs.has_won,
      s.round_number, s.phase, s.scheduled_at::date AS game_date,
      row_number() OVER (
        PARTITION BY fs.team_id
        ORDER BY s.scheduled_at DESC, fs.game_id DESC
      ) AS team_game_rank
    FROM euroleague.final_schedule fs
    JOIN euroleague.schedule s ON s.game_id = fs.game_id
    WHERE s.competition = v_competition
      AND s.season = p_game_year
  ),
  -- Opponent strength is SEASON-WIDE, read straight from
  -- euroleague.team_ppp_ratings_mv (migration 005) -- the same ranks the Team
  -- Ratings surface shows. "Top 3 defenses" therefore means top 3 over the
  -- whole season, which is what the phrase conventionally means, and it stays
  -- stable as the user narrows the date range instead of re-ranking underneath
  -- them. Combining a date range with an opponent-rank filter is rare, and the
  -- ranks are the same object the user would see on the ratings page.
  --
  -- Note this is a deliberate difference from the Israeli onoff_compute, which
  -- re-ranks opponents from the selected window (and averages per-game ratios
  -- while doing it).
  team_ranked AS (
    SELECT r.team_id, r.off_rank, r.def_rank, r.net_rank
    FROM euroleague.team_ppp_ratings_mv r
    WHERE r.competition = v_competition
      AND r.game_year   = p_game_year
  ),
  games AS (
    SELECT sr.*
    FROM schedule_ranked sr
    LEFT JOIN team_ranked tr ON tr.team_id = sr.opp_team_id
    WHERE (p_start_date IS NULL OR sr.game_date >= p_start_date)
      AND (p_end_date   IS NULL OR sr.game_date <= p_end_date)
      AND (v_phases   IS NULL OR sr.phase = ANY(v_phases))
      AND (v_opp_ids  IS NULL OR sr.opp_team_id = ANY(v_opp_ids))
      AND (p_min_gn   IS NULL OR sr.round_number >= p_min_gn)
      AND (p_max_gn   IS NULL OR sr.round_number <= p_max_gn)
      AND (p_last_n_games IS NULL OR sr.team_game_rank <= p_last_n_games)
      AND (v_home_away = 'all'
           OR (v_home_away = 'home' AND sr.is_home)
           OR (v_home_away = 'away' AND NOT sr.is_home))
      AND (v_outcome = 'all'
           OR (v_outcome = 'win'  AND sr.has_won)
           OR (v_outcome = 'loss' AND NOT sr.has_won))
      AND (
        v_rank_side IS NULL OR p_opp_rank_n IS NULL
        OR (v_rank_side = 'top' AND
            CASE v_rank_metric WHEN 'off' THEN tr.off_rank
                               WHEN 'def' THEN tr.def_rank
                               ELSE tr.net_rank END <= p_opp_rank_n)
        OR (v_rank_side = 'bottom' AND
            CASE v_rank_metric WHEN 'off' THEN tr.off_rank
                               WHEN 'def' THEN tr.def_rank
                               ELSE tr.net_rank END
            > (SELECT count(*) FROM team_ranked) - p_opp_rank_n)
      )
  ),
  agg AS (
    SELECT
      c.player_id, c.team_id, c.is_on_key, c.type_lineup,
      sum(c.total_points)::numeric AS pts,
      sum(c.total_poss)::numeric   AS poss,
      sum(c.onoff_minutes)::numeric AS mins,
      sum(c.fg2_made)::bigint AS fg2_made,
      sum(c.fg2_att)::bigint  AS fg2_att,
      sum(c.fg3_made)::bigint AS fg3_made,
      sum(c.fg3_att)::bigint  AS fg3_att
    -- Without a starters filter, the per-game totals; with one, the starters
    -- split. The branch is a literal column tested outside the union, and both
    -- branches have the same column types: otherwise Postgres does not flatten
    -- the union, and scans the whole table instead of using its game index.
    FROM (
      SELECT
      t.player_id, t.team_id, t.game_id, t.game_year, t.is_on_key, t.type_lineup,
      t.total_points, t.total_poss, t.ts_poss_count, t.oreb_count,
      t.oreb_opportunities, t.tov_count, t.steal_count, t.deflection_count,
      t.total_ft_attempts, t.total_fga, t.total_fgm, t.total_fg3_made,
      t.player_ts_poss_count, t.player_tov_count, t.minutes, t.fg2_made, t.fg2_att,
      t.fg3_made, t.fg3_att, t.layup_made, t.layup_att, t.dunk_made, t.dunk_att,
      t.c3_made, t.c3_att, t.c3_known_att, t.onoff_minutes,
      NULL::smallint AS own_starters, NULL::smallint AS opp_starters, true AS from_totals
      FROM euroleague.player_onoff_totals_by_game t
      UNION ALL
      SELECT
      t.player_id, t.team_id, t.game_id, t.game_year, t.is_on_key, t.type_lineup,
      t.total_points, t.total_poss, t.ts_poss_count, t.oreb_count,
      t.oreb_opportunities, t.tov_count, t.steal_count, t.deflection_count,
      t.total_ft_attempts, t.total_fga, t.total_fgm, t.total_fg3_made,
      t.player_ts_poss_count, t.player_tov_count, t.minutes, t.fg2_made, t.fg2_att,
      t.fg3_made, t.fg3_att, t.layup_made, t.layup_att, t.dunk_made, t.dunk_att,
      t.c3_made, t.c3_att, t.c3_known_att, t.onoff_minutes,
      t.own_starters, t.opp_starters, false
      FROM euroleague.player_four_factors_by_game t
    ) c
    JOIN games g ON g.game_id = c.game_id AND g.team_id = c.team_id
    WHERE from_totals = (COALESCE(p_num_starters_off_min, p_num_starters_off_max, p_num_starters_def_min, p_num_starters_def_max) IS NULL)
      AND (p_num_starters_off_min IS NULL OR c.own_starters >= p_num_starters_off_min)
      AND (p_num_starters_off_max IS NULL OR c.own_starters <= p_num_starters_off_max)
      AND (p_num_starters_def_min IS NULL OR c.opp_starters >= p_num_starters_def_min)
      AND (p_num_starters_def_max IS NULL OR c.opp_starters <= p_num_starters_def_max)
      AND (v_team_ids IS NULL OR c.team_id = ANY(v_team_ids))
    GROUP BY c.player_id, c.team_id, c.is_on_key, c.type_lineup
  ),
  pivoted AS (
    SELECT
      a.player_id, a.team_id,
      max(a.pts)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_pts,
      max(a.poss) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_poss,
      max(a.pts)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_pts,
      max(a.poss) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_poss,
      max(a.pts)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_pts,
      max(a.poss) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_poss,
      max(a.pts)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_pts,
      max(a.poss) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_poss,
      max(a.mins) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS mins_on,
      max(a.fg2_made) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_fg2_made,
      max(a.fg2_att)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_fg2_att,
      max(a.fg3_made) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_fg3_made,
      max(a.fg3_att)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 1) AS off_on_fg3_att,
      max(a.fg2_made) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_fg2_made,
      max(a.fg2_att)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_fg2_att,
      max(a.fg3_made) FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_fg3_made,
      max(a.fg3_att)  FILTER (WHERE a.type_lineup = 'offense' AND a.is_on_key = 0) AS off_off_fg3_att,
      max(a.fg2_made) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_fg2_made,
      max(a.fg2_att)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_fg2_att,
      max(a.fg3_made) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_fg3_made,
      max(a.fg3_att)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 1) AS def_on_fg3_att,
      max(a.fg2_made) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_fg2_made,
      max(a.fg2_att)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_fg2_att,
      max(a.fg3_made) FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_fg3_made,
      max(a.fg3_att)  FILTER (WHERE a.type_lineup = 'defense' AND a.is_on_key = 0) AS def_off_fg3_att
    FROM agg a
    GROUP BY a.player_id, a.team_id
  ),
  rated AS (
    SELECT
      p.*,
      round(100.0 * p.off_on_pts  / NULLIF(p.off_on_poss, 0), 1)  AS off_on_ppp,
      round(100.0 * p.off_off_pts / NULLIF(p.off_off_poss, 0), 1) AS off_off_ppp,
      round(100.0 * p.def_on_pts  / NULLIF(p.def_on_poss, 0), 1)  AS def_on_ppp,
      round(100.0 * p.def_off_pts / NULLIF(p.def_off_poss, 0), 1) AS def_off_ppp
    FROM pivoted p
    WHERE least(
            COALESCE(p.off_on_poss, 0), COALESCE(p.off_off_poss, 0),
            COALESCE(p.def_on_poss, 0), COALESCE(p.def_off_poss, 0)
          ) >= COALESCE(p_min_all, 0)
      AND COALESCE(p.off_on_poss, 0) >= COALESCE(p_min_on, 0)
  ),
  diffed AS (
    SELECT
      r.*,
      r.off_on_ppp - r.def_on_ppp   AS on_net,
      r.off_off_ppp - r.def_off_ppp AS off_net,
      r.off_on_ppp - r.off_off_ppp  AS off_diff,
      r.def_on_ppp - r.def_off_ppp  AS def_diff,
      (r.off_on_ppp - r.off_off_ppp) - (r.def_on_ppp - r.def_off_ppp) AS net_diff
    FROM rated r
  ),
  ranked AS (
  SELECT
    t.display_name AS "Team",
    btrim(split_part(pl.display_name, ',', 2)) AS "First Name",
    btrim(split_part(pl.display_name, ',', 1)) AS "Last Name",
    -- Aliased to the RETURNS TABLE names: those apply to the function result,
    -- not to an inner CTE, so the final WHERE/ORDER BY needs them here.
    d.net_diff            AS "Net RTG Diff",
    d.off_diff            AS "Off ON Diff",
    d.def_diff            AS "Def ON Diff",
    d.off_on_ppp          AS "Off ON PPP",
    d.def_on_ppp          AS "Def ON PPP",
    d.on_net              AS "On Net RTG",
    d.off_off_ppp         AS "Off OFF PPP",
    d.def_off_ppp         AS "Def OFF PPP",
    d.off_net             AS "Off Net RTG",
    d.off_on_poss         AS "ON Poss",
    d.off_off_poss        AS "OFF Poss",
    round(d.mins_on, 1)   AS minutes,
    percent_rank() OVER (ORDER BY d.net_diff)     AS pr_net,
    percent_rank() OVER (ORDER BY d.off_on_ppp)   AS pr_off_on,
    percent_rank() OVER (ORDER BY d.off_off_ppp)  AS pr_off_off,
    percent_rank() OVER (ORDER BY d.def_on_ppp DESC)  AS pr_def_on_inv,
    percent_rank() OVER (ORDER BY d.def_off_ppp DESC) AS pr_def_off_inv,
    percent_rank() OVER (ORDER BY d.off_diff)     AS pr_off_on_d,
    percent_rank() OVER (ORDER BY d.def_diff)     AS pr_def_on_d,
    percent_rank() OVER (ORDER BY d.def_diff DESC) AS pr_def_on_d_inv,
    percent_rank() OVER (ORDER BY d.on_net)       AS pr_on_net,
    percent_rank() OVER (ORDER BY d.off_net)      AS pr_off_net,
    d.player_id, d.team_id,
    d.off_on_fg2_made, d.off_on_fg2_att, d.off_on_fg3_made, d.off_on_fg3_att,
    d.off_off_fg2_made, d.off_off_fg2_att, d.off_off_fg3_made, d.off_off_fg3_att,
    d.def_on_fg2_made, d.def_on_fg2_att, d.def_on_fg3_made, d.def_on_fg3_att,
    d.def_off_fg2_made, d.def_off_fg2_att, d.def_off_fg3_made, d.def_off_fg3_att
  FROM diffed d
  JOIN euroleague.players pl ON pl.player_id = d.player_id
  JOIN euroleague.teams   t  ON t.team_id    = d.team_id
  )
  -- min_net is enforced AFTER the percentile window, matching the Israeli
  -- pipeline order: percentiles describe the full eligible population.
  SELECT * FROM ranked r
  WHERE p_min_net IS NULL OR r."Net RTG Diff" >= p_min_net
  ORDER BY r."Net RTG Diff" DESC NULLS LAST, r."Team", r."Last Name", r."First Name";
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.four_factors_dashboard_compute(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer, p_num_starters_off_min integer DEFAULT NULL::integer, p_num_starters_off_max integer DEFAULT NULL::integer, p_num_starters_def_min integer DEFAULT NULL::integer, p_num_starters_def_max integer DEFAULT NULL::integer)
 RETURNS TABLE(player_id bigint, team_id bigint, firstname text, lastname text, team_name text, game_year integer, off_on_ts numeric, off_off_ts numeric, def_on_ts numeric, def_off_ts numeric, off_on_efg numeric, off_off_efg numeric, def_on_efg numeric, def_off_efg numeric, off_on_oreb numeric, off_off_oreb numeric, def_on_oreb numeric, def_off_oreb numeric, off_on_tov numeric, off_off_tov numeric, def_on_tov numeric, def_off_tov numeric, def_on_disruptions numeric, def_off_disruptions numeric, off_on_ftr numeric, off_off_ftr numeric, def_on_ftr numeric, def_off_ftr numeric, off_on_poss bigint, off_off_poss bigint, def_on_poss bigint, def_off_poss bigint, "Off eFG% Diff" numeric, "Off TS% Diff" numeric, "Off OREB% Diff" numeric, "Off TOV% Diff" numeric, "Off FTR Diff" numeric, "Def eFG% Diff" numeric, "Def TS% Diff" numeric, "Def OREB% Diff" numeric, "Def TOV% Diff" numeric, "Def FTR Diff" numeric, "Def Disruptions/100 Diff" numeric, "Net RTG Diff" numeric, "Off ON Diff" numeric, "Def ON Diff" numeric, minutes numeric, off_on_ppp numeric, off_off_ppp numeric, def_on_ppp numeric, def_off_ppp numeric)
 LANGUAGE sql
 STABLE
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH n AS (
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
  SELECT fs.game_id, fs.team_id, fs.opp_team_id, fs.is_home, fs.has_won,
    s.round_number, s.phase, s.scheduled_at::date game_date,
    row_number() OVER (PARTITION BY fs.team_id ORDER BY s.scheduled_at DESC, fs.game_id DESC) team_game_rank
  FROM euroleague.final_schedule fs JOIN euroleague.schedule s USING (game_id)
  CROSS JOIN n WHERE s.competition=n.competition AND s.season=p_game_year
), team_ranked AS (
  SELECT r.team_id,r.off_rank,r.def_rank,r.net_rank,count(*) OVER() team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN n
  WHERE r.competition=n.competition AND r.game_year=p_game_year
), games AS MATERIALIZED (
  SELECT sr.game_id,sr.team_id FROM schedule_ranked sr CROSS JOIN n
  LEFT JOIN team_ranked tr ON tr.team_id=sr.opp_team_id
  WHERE (p_start_date IS NULL OR sr.game_date>=p_start_date)
    AND (p_end_date IS NULL OR sr.game_date<=p_end_date)
    AND (n.phases IS NULL OR sr.phase=ANY(n.phases))
    AND (n.opp_ids IS NULL OR sr.opp_team_id=ANY(n.opp_ids))
    AND (p_min_gn IS NULL OR sr.round_number>=p_min_gn)
    AND (p_max_gn IS NULL OR sr.round_number<=p_max_gn)
    AND (p_last_n_games IS NULL OR sr.team_game_rank<=p_last_n_games)
    AND (n.home_away='all' OR n.home_away='home' AND sr.is_home OR n.home_away='away' AND NOT sr.is_home)
    AND (n.outcome='all' OR n.outcome='win' AND sr.has_won OR n.outcome='loss' AND NOT sr.has_won)
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR n.rank_side='top' AND CASE n.rank_metric WHEN 'off' THEN tr.off_rank WHEN 'def' THEN tr.def_rank ELSE tr.net_rank END<=p_opp_rank_n
      OR n.rank_side='bottom' AND CASE n.rank_metric WHEN 'off' THEN tr.off_rank WHEN 'def' THEN tr.def_rank ELSE tr.net_rank END>tr.team_count-p_opp_rank_n)
), agg AS (
  SELECT c.player_id,c.team_id,c.is_on_key,c.type_lineup,
    sum(c.total_points)::numeric pts,sum(c.total_poss)::bigint poss,
    sum(c.onoff_minutes)::numeric mins,sum(c.ts_poss_count)::bigint ts_poss,
    sum(c.oreb_count)::bigint oreb,sum(c.oreb_opportunities)::bigint oreb_opp,
    sum(c.tov_count)::bigint tov,sum(c.steal_count)::bigint steals,
    sum(c.deflection_count)::bigint deflections,sum(c.total_ft_attempts)::bigint fta,
    sum(c.total_fga)::bigint fga,sum(c.total_fgm)::bigint fgm,
    sum(c.total_fg3_made)::bigint fg3m
  -- Without a starters filter, the per-game totals; with one, the starters
  -- split. The branch is a literal column tested outside the union, and both
  -- branches have the same column types: otherwise Postgres does not flatten
  -- the union, and scans the whole table instead of using its game index.
  FROM (
    SELECT
    t.player_id, t.team_id, t.game_id, t.game_year, t.is_on_key, t.type_lineup,
    t.total_points, t.total_poss, t.ts_poss_count, t.oreb_count,
    t.oreb_opportunities, t.tov_count, t.steal_count, t.deflection_count,
    t.total_ft_attempts, t.total_fga, t.total_fgm, t.total_fg3_made,
    t.player_ts_poss_count, t.player_tov_count, t.minutes, t.fg2_made, t.fg2_att,
    t.fg3_made, t.fg3_att, t.layup_made, t.layup_att, t.dunk_made, t.dunk_att,
    t.c3_made, t.c3_att, t.c3_known_att, t.onoff_minutes,
    NULL::smallint AS own_starters, NULL::smallint AS opp_starters, true AS from_totals
    FROM euroleague.player_onoff_totals_by_game t
    UNION ALL
    SELECT
    t.player_id, t.team_id, t.game_id, t.game_year, t.is_on_key, t.type_lineup,
    t.total_points, t.total_poss, t.ts_poss_count, t.oreb_count,
    t.oreb_opportunities, t.tov_count, t.steal_count, t.deflection_count,
    t.total_ft_attempts, t.total_fga, t.total_fgm, t.total_fg3_made,
    t.player_ts_poss_count, t.player_tov_count, t.minutes, t.fg2_made, t.fg2_att,
    t.fg3_made, t.fg3_att, t.layup_made, t.layup_att, t.dunk_made, t.dunk_att,
    t.c3_made, t.c3_att, t.c3_known_att, t.onoff_minutes,
    t.own_starters, t.opp_starters, false
    FROM euroleague.player_four_factors_by_game t
  ) c JOIN games g USING(game_id,team_id) CROSS JOIN n
  WHERE from_totals = (COALESCE(p_num_starters_off_min, p_num_starters_off_max, p_num_starters_def_min, p_num_starters_def_max) IS NULL)
    AND (p_num_starters_off_min IS NULL OR c.own_starters>=p_num_starters_off_min)
    AND (p_num_starters_off_max IS NULL OR c.own_starters<=p_num_starters_off_max)
    AND (p_num_starters_def_min IS NULL OR c.opp_starters>=p_num_starters_def_min)
    AND (p_num_starters_def_max IS NULL OR c.opp_starters<=p_num_starters_def_max)
    AND (n.team_ids IS NULL OR c.team_id=ANY(n.team_ids))
  GROUP BY c.player_id,c.team_id,c.is_on_key,c.type_lineup
), rates AS (
  SELECT a.*,
    a.pts/nullif(2*a.ts_poss,0)::numeric ts_pct,
    (a.fgm+0.5*a.fg3m)/nullif(a.fga,0)::numeric efg_pct,
    a.oreb/nullif(a.oreb_opp,0)::numeric oreb_pct,
    a.tov/nullif(a.poss,0)::numeric tov_pct,
    (a.steals+a.deflections)/nullif(a.poss,0)::numeric disruption_rate,
    a.fta/nullif(a.fga,0)::numeric ftr,
    round(100.0*a.pts/nullif(a.poss,0),1) ppp
  FROM agg a
), p AS (
  SELECT r.player_id,r.team_id,
    max(ts_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_ts,max(ts_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_ts,max(ts_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_ts,max(ts_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_ts,
    max(efg_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_efg,max(efg_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_efg,max(efg_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_efg,max(efg_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_efg,
    max(oreb_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_oreb,max(oreb_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_oreb,max(oreb_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_oreb,max(oreb_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_oreb,
    max(tov_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_tov,max(tov_pct) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_tov,max(tov_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_tov,max(tov_pct) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_tov,
    max(disruption_rate) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_disr,max(disruption_rate) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_disr,
    max(ftr) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_ftr,max(ftr) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_ftr,max(ftr) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_ftr,max(ftr) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_ftr,
    max(poss) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_poss,max(poss) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_poss,max(poss) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_poss,max(poss) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_poss,
    max(ppp) FILTER(WHERE type_lineup='offense' AND is_on_key=1) off_on_ppp,max(ppp) FILTER(WHERE type_lineup='offense' AND is_on_key=0) off_off_ppp,max(ppp) FILTER(WHERE type_lineup='defense' AND is_on_key=1) def_on_ppp,max(ppp) FILTER(WHERE type_lineup='defense' AND is_on_key=0) def_off_ppp,
    max(mins) FILTER(WHERE type_lineup='offense' AND is_on_key=1) mins_on
  FROM rates r GROUP BY r.player_id,r.team_id
)
SELECT p.player_id,p.team_id,btrim(split_part(pl.display_name,',',2)),btrim(split_part(pl.display_name,',',1)),t.display_name,p_game_year,
  p.off_on_ts,p.off_off_ts,p.def_on_ts,p.def_off_ts,p.off_on_efg,p.off_off_efg,p.def_on_efg,p.def_off_efg,
  p.off_on_oreb,p.off_off_oreb,p.def_on_oreb,p.def_off_oreb,p.off_on_tov,p.off_off_tov,p.def_on_tov,p.def_off_tov,
  p.def_on_disr,p.def_off_disr,p.off_on_ftr,p.off_off_ftr,p.def_on_ftr,p.def_off_ftr,
  p.off_on_poss,p.off_off_poss,p.def_on_poss,p.def_off_poss,
  round(100*(p.off_on_efg-p.off_off_efg),1),round(100*(p.off_on_ts-p.off_off_ts),1),round(100*(p.off_on_oreb-p.off_off_oreb),1),round(100*(p.off_on_tov-p.off_off_tov),1),round(100*(p.off_on_ftr-p.off_off_ftr),1),
  round(100*(p.def_on_efg-p.def_off_efg),1),round(100*(p.def_on_ts-p.def_off_ts),1),round(100*(p.def_on_oreb-p.def_off_oreb),1),round(100*(p.def_on_tov-p.def_off_tov),1),round(100*(p.def_on_ftr-p.def_off_ftr),1),round(100*(p.def_on_disr-p.def_off_disr),1),
  CASE WHEN (p.off_on_ppp-p.off_off_ppp)-(p.def_on_ppp-p.def_off_ppp) IS NOT NULL
    THEN (p.off_on_ppp-p.off_off_ppp)-(p.def_on_ppp-p.def_off_ppp) END,
  CASE WHEN (p.off_on_ppp-p.off_off_ppp)-(p.def_on_ppp-p.def_off_ppp) IS NOT NULL
    THEN p.off_on_ppp-p.off_off_ppp END,
  CASE WHEN (p.off_on_ppp-p.off_off_ppp)-(p.def_on_ppp-p.def_off_ppp) IS NOT NULL
    THEN p.def_on_ppp-p.def_off_ppp END,
  CASE WHEN (p.off_on_ppp-p.off_off_ppp)-(p.def_on_ppp-p.def_off_ppp) IS NOT NULL
    THEN round(p.mins_on,1) END,
  -- Ungated, unlike the diffs above: a rating that exists is reportable even
  -- when its opposite side is missing and the difference is therefore NULL.
  p.off_on_ppp, p.off_off_ppp, p.def_on_ppp, p.def_off_ppp
FROM p JOIN euroleague.players pl USING(player_id) JOIN euroleague.teams t USING(team_id)
$function$;
