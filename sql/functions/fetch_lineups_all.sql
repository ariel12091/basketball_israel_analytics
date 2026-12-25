-- DROP FUNCTION basketball_test.fetch_lineups_all(int2, _int4, _int4, _int4, bool, date, date, int4, int4, text, text, text, text, text, int4, text, int4, text, int4, bool, int4, int4, int4, int4, int4);

CREATE OR REPLACE FUNCTION basketball_test.fetch_lineups_all(p_num_lineup smallint, p_team_ids integer[] DEFAULT NULL::integer[], p_player_ids integer[] DEFAULT NULL::integer[], p_player_off_ids integer[] DEFAULT NULL::integer[], p_exact boolean DEFAULT true, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_min_poss integer DEFAULT 20, p_game_year integer DEFAULT NULL::integer, p_game_type_csv text DEFAULT NULL::text, p_opp_team_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT 'all'::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT 'net'::text, p_max_margin integer DEFAULT NULL::integer, p_margin_status text DEFAULT 'all'::text, p_max_time_remaining integer DEFAULT NULL::integer, p_ot_margin_filter boolean DEFAULT false, p_min_gn integer DEFAULT NULL, p_max_gn integer DEFAULT NULL, p_last_n_games integer DEFAULT NULL, p_num_starters_off integer DEFAULT NULL, p_num_starters_def integer DEFAULT NULL, p_num_starters_off_min integer DEFAULT NULL, p_num_starters_off_max integer DEFAULT NULL, p_num_starters_def_min integer DEFAULT NULL, p_num_starters_def_max integer DEFAULT NULL)
 RETURNS TABLE(team_id integer, sub_lineup_hash text, num_lineup smallint, player_ids integer[], player_names text[], player_names_str text, off_poss integer, off_pts integer, off_ppp numeric, def_poss integer, def_pts integer, def_ppp numeric, net_rtg numeric, minutes numeric, num_starters numeric, game_year integer, off_fg2_made integer, off_fg2_att integer, off_fg3_made integer, off_fg3_att integer, def_fg2_made integer, def_fg2_att integer, def_fg3_made integer, def_fg3_att integer)
 LANGUAGE plpgsql
 STABLE
 SET plan_cache_mode = force_custom_plan
 -- sub_starters joins CTEs the planner estimates at one row; with nested loops
 -- the size-3 filtered path ran past 90 s (1.3 s without), as
 -- refresh_sub_lineups_stats already guards against.
 SET enable_nestloop = off
AS $function$
DECLARE
  v_ids_norm  int4[];
  v_sel_cnt   int;
  v_off_norm  int4[];
  v_game_types int4[];
  v_opp_ids    int4[];
  v_home_away       text;
  v_outcome         text;
  v_opp_rank_side   text;
  v_opp_rank_metric text;
  v_margin_status   text;
  v_clutch_active   boolean;
  v_starters_active boolean;
  v_use_fast_path   boolean;
  v_use_starters_fast_path boolean;
  v_season_start    date;
  v_season_end      date;
  v_full_window     boolean;
BEGIN
  -- [Input Normalization]
  IF p_player_ids IS NOT NULL THEN
    SELECT ARRAY(SELECT DISTINCT x FROM unnest(p_player_ids) x ORDER BY x), cardinality(p_player_ids) INTO v_ids_norm, v_sel_cnt;
  ELSE
    v_ids_norm := NULL; v_sel_cnt := 0;
  END IF;

  IF p_player_off_ids IS NOT NULL THEN
    SELECT ARRAY(SELECT DISTINCT x FROM unnest(p_player_off_ids) x ORDER BY x) INTO v_off_norm;
  ELSE
    v_off_norm := NULL;
  END IF;

  v_home_away       := COALESCE(NULLIF(btrim(p_home_away), ''), 'all');
  v_outcome         := COALESCE(NULLIF(btrim(p_outcome), ''), 'all');
  v_opp_rank_side   := COALESCE(NULLIF(btrim(p_opp_rank_side), ''), 'all');
  v_opp_rank_metric := COALESCE(NULLIF(btrim(p_opp_rank_metric), ''), 'net');
  v_margin_status   := COALESCE(NULLIF(btrim(p_margin_status), ''), 'all');
  v_clutch_active   := (p_max_margin IS NOT NULL OR v_margin_status <> 'all' OR p_max_time_remaining IS NOT NULL);
  v_starters_active := (p_num_starters_off IS NOT NULL OR p_num_starters_def IS NOT NULL
                        OR p_num_starters_off_min IS NOT NULL OR p_num_starters_off_max IS NOT NULL
                        OR p_num_starters_def_min IS NOT NULL OR p_num_starters_def_max IS NOT NULL);

  IF p_game_year IS NOT NULL THEN
    -- sub_lineups_stats holds the season from its first regular-season game.
    v_season_start := basketball_test.season_start_date(p_game_year);
    v_season_end   := make_date(p_game_year, 7, 1);
  ELSE
    v_season_start := NULL;
    v_season_end   := NULL;
  END IF;

  v_full_window :=
    p_game_year IS NOT NULL
    AND p_start_date IS NOT NULL
    AND p_end_date IS NOT NULL
    AND p_start_date <= v_season_start
    -- ...and holds no pre-season game, which the season table leaves out.
    AND NOT EXISTS (SELECT 1 FROM basketball_test.schedule sch
                     WHERE sch.game_year = p_game_year
                       AND sch.game_date >= p_start_date
                       AND sch.game_date < v_season_start)
    AND p_end_date >= v_season_end;

  -- Parse CSVs
  IF p_game_type_csv IS NOT NULL AND length(btrim(p_game_type_csv)) > 0 THEN
      v_game_types := ARRAY(SELECT DISTINCT x::int4 FROM unnest(string_to_array(regexp_replace(p_game_type_csv, '\s+', '', 'g'), ',')) x WHERE x <> '' ORDER BY 1);
  END IF;
  
  IF p_opp_team_ids_csv IS NOT NULL AND length(btrim(p_opp_team_ids_csv)) > 0 THEN
      v_opp_ids := ARRAY(SELECT DISTINCT x::int4 FROM unnest(string_to_array(regexp_replace(p_opp_team_ids_csv, '\s+', '', 'g'), ',')) x WHERE x <> '' ORDER BY 1);
  END IF;

  -- Fast Path Check
  v_use_fast_path := ((p_start_date IS NULL AND p_end_date IS NULL) OR v_full_window)
    AND v_game_types IS NULL AND v_opp_ids IS NULL
    AND v_home_away = 'all' AND v_outcome = 'all'
    AND (v_opp_rank_side = 'all' OR p_opp_rank_n IS NULL)
    AND NOT v_clutch_active
    AND NOT v_starters_active
    AND p_min_gn IS NULL AND p_max_gn IS NULL AND p_last_n_games IS NULL;

  -- Starters-only full-window queries can read the keyed MV directly without
  -- building the schedule/ranking filter CTEs. sub_lineups_stats remains the
  -- starters-free fast path above.
  v_use_starters_fast_path := v_starters_active
    AND NOT v_clutch_active
    AND ((p_start_date IS NULL AND p_end_date IS NULL) OR v_full_window)
    AND v_game_types IS NULL AND v_opp_ids IS NULL
    AND v_home_away = 'all' AND v_outcome = 'all'
    AND (v_opp_rank_side = 'all' OR p_opp_rank_n IS NULL)
    AND p_min_gn IS NULL AND p_max_gn IS NULL AND p_last_n_games IS NULL;

  -- 1) Fast path
  IF v_use_fast_path THEN
    RETURN QUERY
    SELECT
      s.team_id, s.sub_lineup_hash::text, s.num_lineup, s.player_ids, s.player_names, s.player_names_str,
      s.off_poss, s.off_pts, s.off_ppp, s.def_poss, s.def_pts, s.def_ppp,
      ROUND(s.off_ppp - s.def_ppp, 1) AS net_rtg, s.minutes,
      -- Possession-weighted average of the group's own starters per game, the
      -- same quantity and rounding as the two filtered branches' sub_starters. This
      -- previously returned s.num_lineup::numeric -- the group size -- so the
      -- column silently meant one thing on the fast path and another whenever a
      -- filter forced a dynamic path.
      ROUND(s.starters_poss_num / NULLIF(s.off_poss + s.def_poss, 0), 2) AS num_starters, s.game_year,
      s.off_fg2_made, s.off_fg2_att, s.off_fg3_made, s.off_fg3_att,
      s.def_fg2_made, s.def_fg2_att, s.def_fg3_made, s.def_fg3_att
    FROM basketball_test.sub_lineups_stats s
    WHERE s.num_lineup = p_num_lineup
      AND (p_team_ids  IS NULL OR s.team_id   = ANY(p_team_ids))
      AND (p_game_year IS NULL OR s.game_year = p_game_year)
      AND (v_ids_norm IS NULL OR
           CASE WHEN NOT p_exact THEN s.player_ids @> v_ids_norm
                WHEN v_sel_cnt = s.num_lineup THEN s.player_ids @> v_ids_norm AND s.player_ids <@ v_ids_norm
                WHEN v_sel_cnt < s.num_lineup THEN s.player_ids @> v_ids_norm
                ELSE FALSE END)
      AND (v_off_norm IS NULL OR NOT (s.player_ids && v_off_norm))
      AND (COALESCE(s.off_poss,0) + COALESCE(s.def_poss,0)) >= p_min_poss;
    RETURN;
  END IF;

  -- 2) Filtered Path
  IF v_clutch_active THEN
  -- ============================================================
  -- CLUTCH PATH: Use raw df_pts_poss_lineups_longer_mv
  -- ============================================================
  RETURN QUERY
  WITH
  schedule_ranked AS (
    SELECT
      fsr.game_id,
      fsr.team_id,
      fsr.game_year,
      ROW_NUMBER() OVER (
        PARTITION BY fsr.team_id, fsr.game_year
        ORDER BY fsr.game_date DESC NULLS LAST, fsr.game_id DESC
      ) AS rn_recent
    FROM basketball_test.final_schedule_mv fsr
    WHERE (p_game_year IS NULL OR fsr.game_year = p_game_year)
  ),
  games_base AS (
    SELECT fs.game_id, fs.team_id, fs.game_year, fs.opp_team_id, fs.is_home, fs.has_won
    FROM basketball_test.final_schedule_mv fs
    JOIN schedule_ranked sr
      ON sr.game_id = fs.game_id
     AND sr.team_id = fs.team_id
     AND sr.game_year = fs.game_year
    WHERE (p_game_year IS NULL OR fs.game_year = p_game_year)
      AND (p_start_date IS NULL OR fs.game_date >= p_start_date)
      AND (p_end_date   IS NULL OR fs.game_date <= p_end_date)
      AND (v_game_types IS NULL OR fs.game_type = ANY(v_game_types))
      AND (v_opp_ids    IS NULL OR fs.opp_team_id = ANY(v_opp_ids))
      AND (v_home_away = 'all' OR (v_home_away = 'home' AND fs.is_home) OR (v_home_away = 'away' AND NOT fs.is_home))
      AND (v_outcome = 'all'   OR (v_outcome = 'win' AND fs.has_won IS TRUE) OR (v_outcome = 'loss' AND fs.has_won IS FALSE))
      AND (p_min_gn IS NULL OR fs.gn >= p_min_gn)
      AND (p_max_gn IS NULL OR fs.gn <= p_max_gn)
      AND (p_last_n_games IS NULL OR sr.rn_recent <= p_last_n_games)
  ),
  games_ranked AS (
    SELECT gb.game_id, gb.team_id, gb.game_year,
           CASE WHEN v_opp_rank_side IN ('top', 'bottom') THEN
             CASE v_opp_rank_metric
               WHEN 'off' THEN r.rank_off_ppp
               WHEN 'def' THEN r.rank_def_ppp
               ELSE r.rank_net_rtg
             END
           ELSE NULL END AS opp_rank,
           CASE WHEN v_opp_rank_side = 'bottom' THEN
             MAX(CASE v_opp_rank_metric
                   WHEN 'off' THEN r.rank_off_ppp
                   WHEN 'def' THEN r.rank_def_ppp
                   ELSE r.rank_net_rtg
                 END) OVER (PARTITION BY gb.game_year)
           ELSE NULL END AS max_rank
    FROM games_base gb
    LEFT JOIN basketball_test.team_ppp_ratings_mv r
      ON r.game_year::integer = gb.game_year
      AND r.team_id::integer  = gb.opp_team_id
      AND v_opp_rank_side IN ('top', 'bottom')
  ),
  games_filtered AS (
    SELECT gr.game_id, gr.team_id, gr.game_year
    FROM games_ranked gr
    WHERE NOT v_use_starters_fast_path
      AND (
        v_opp_rank_side = 'all' OR p_opp_rank_n IS NULL
        OR (v_opp_rank_side = 'top'    AND gr.opp_rank <= p_opp_rank_n)
        OR (v_opp_rank_side = 'bottom' AND gr.opp_rank >= (gr.max_rank - p_opp_rank_n + 1))
      )
  ),
  sub_identity AS (
    SELECT s.team_id, s.game_year, s.sub_lineup_hash, s.player_ids, s.num_lineup, s.lineup_hash
    FROM basketball_test.sub_lineups s
    WHERE p_num_lineup IN (2,3,4) AND s.num_lineup = p_num_lineup
      AND (p_team_ids IS NULL OR s.team_id = ANY(p_team_ids))
      AND (p_game_year IS NULL OR s.game_year = p_game_year)
      AND (v_ids_norm IS NULL OR
           CASE WHEN NOT p_exact THEN s.player_ids @> v_ids_norm
                WHEN v_sel_cnt = s.num_lineup THEN s.player_ids @> v_ids_norm AND s.player_ids <@ v_ids_norm
                WHEN v_sel_cnt < s.num_lineup THEN s.player_ids @> v_ids_norm
                ELSE FALSE END)
      AND (v_off_norm IS NULL OR NOT (s.player_ids && v_off_norm))
    UNION ALL
    SELECT l.team_id, l.game_year, l.lineup_hash::text AS sub_lineup_hash,
           ARRAY_AGG(DISTINCT l.player_id ORDER BY l.player_id)::int4[] AS player_ids,
           5::int2 AS num_lineup, l.lineup_hash
    FROM basketball_test.lineups_lookup_on l
    WHERE p_num_lineup = 5
      AND (p_team_ids IS NULL OR l.team_id = ANY(p_team_ids))
      AND (p_game_year IS NULL OR l.game_year = p_game_year)
    GROUP BY l.team_id, l.game_year, l.lineup_hash
    HAVING cardinality(ARRAY_AGG(DISTINCT l.player_id)) = 5
      AND (v_ids_norm IS NULL OR
           CASE WHEN NOT p_exact THEN ARRAY_AGG(l.player_id) @> v_ids_norm
                WHEN cardinality(v_ids_norm) = 5 THEN ARRAY_AGG(l.player_id) @> v_ids_norm AND ARRAY_AGG(l.player_id) <@ v_ids_norm
                WHEN cardinality(v_ids_norm) < 5 THEN ARRAY_AGG(l.player_id) @> v_ids_norm
                ELSE FALSE END)
      AND (v_off_norm IS NULL OR NOT (ARRAY_AGG(l.player_id) && v_off_norm))
  ),
  -- Clutch: aggregate from raw MV with clutch WHERE
  -- NOTE: Use pre-shot margin (subtract points scored from current score)
  -- Filter clutch-qualifying actions first
  clutch_actions AS (
    SELECT d.id, d.team_id, d.game_id, gf.game_year, d.lineup_hash::text AS lineup_hash,
           d.type_lineup, d.segment_id, d.end_game_seconds_remaining,
           d.event_elapsed_seconds,
           CASE WHEN d.final_end_poss IS TRUE THEN 1 ELSE 0 END AS final_end_flag,
           d.team_score,
           d.num_starters,
           d.credit_lineup_hash::text AS credit_lineup_hash,
           d.credit_segment_id,
           d.credit_num_starters,
           -- The starters filter is two filters: events follow the credited
           -- lineup, floor time the physical one.
           (    (COALESCE(p_num_starters_off_min, p_num_starters_off) IS NULL OR d.credit_own_starters >= COALESCE(p_num_starters_off_min, p_num_starters_off))
            AND (COALESCE(p_num_starters_off_max, p_num_starters_off) IS NULL OR d.credit_own_starters <= COALESCE(p_num_starters_off_max, p_num_starters_off))
            AND (COALESCE(p_num_starters_def_min, p_num_starters_def) IS NULL OR d.credit_opp_starters >= COALESCE(p_num_starters_def_min, p_num_starters_def))
            AND (COALESCE(p_num_starters_def_max, p_num_starters_def) IS NULL OR d.credit_opp_starters <= COALESCE(p_num_starters_def_max, p_num_starters_def))) AS event_ok,
           (    (COALESCE(p_num_starters_off_min, p_num_starters_off) IS NULL OR d.own_starters >= COALESCE(p_num_starters_off_min, p_num_starters_off))
            AND (COALESCE(p_num_starters_off_max, p_num_starters_off) IS NULL OR d.own_starters <= COALESCE(p_num_starters_off_max, p_num_starters_off))
            AND (COALESCE(p_num_starters_def_min, p_num_starters_def) IS NULL OR d.opp_starters >= COALESCE(p_num_starters_def_min, p_num_starters_def))
            AND (COALESCE(p_num_starters_def_max, p_num_starters_def) IS NULL OR d.opp_starters <= COALESCE(p_num_starters_def_max, p_num_starters_def))) AS time_ok,
           CASE WHEN d.type = 'shot' AND d.parameters_points = 2 AND d.parameters_made = 'made' THEN 1 ELSE 0 END AS fg2_made,
           CASE WHEN d.type = 'shot' AND d.parameters_points = 2 THEN 1 ELSE 0 END AS fg2_att,
           CASE WHEN d.type = 'shot' AND d.parameters_points = 3 AND d.parameters_made = 'made' THEN 1 ELSE 0 END AS fg3_made,
           CASE WHEN d.type = 'shot' AND d.parameters_points = 3 THEN 1 ELSE 0 END AS fg3_att
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    JOIN games_filtered gf ON gf.game_id = d.game_id AND gf.team_id = d.team_id
    WHERE (p_game_year IS NULL OR gf.game_year = p_game_year)
      AND (p_max_margin IS NULL
           OR ABS(CASE WHEN d.type_lineup = 'offense'
                       THEN (d.own_team_score - COALESCE(d.team_score, 0)) - d.opp_team_score
                       ELSE d.own_team_score - (d.opp_team_score - COALESCE(d.team_score, 0))
                  END) <= p_max_margin
           OR (d.quarter > 4 AND NOT COALESCE(p_ot_margin_filter, FALSE)))
      AND (v_margin_status = 'all'
           OR (v_margin_status = 'leading'  AND
               CASE WHEN d.type_lineup = 'offense'
                    THEN (d.own_team_score - COALESCE(d.team_score, 0)) > d.opp_team_score
                    ELSE d.own_team_score > (d.opp_team_score - COALESCE(d.team_score, 0))
               END)
           OR (v_margin_status = 'trailing' AND
               CASE WHEN d.type_lineup = 'offense'
                    THEN (d.own_team_score - COALESCE(d.team_score, 0)) < d.opp_team_score
                    ELSE d.own_team_score < (d.opp_team_score - COALESCE(d.team_score, 0))
               END)
           OR (v_margin_status = 'tied'     AND
               CASE WHEN d.type_lineup = 'offense'
                    THEN (d.own_team_score - COALESCE(d.team_score, 0)) = d.opp_team_score
                    ELSE d.own_team_score = (d.opp_team_score - COALESCE(d.team_score, 0))
               END)
           OR (d.quarter > 4 AND NOT COALESCE(p_ot_margin_filter, FALSE)))
      AND (p_max_time_remaining IS NULL OR d.end_game_seconds_remaining <= p_max_time_remaining OR d.quarter > 4)
  ),
  -- Stint duration per PHYSICAL segment (no type_lineup - captures full floor
  -- time). Never keyed on credit: a lineup's time is the time it was on the floor.
  segment_times AS (
    SELECT ca.team_id, ca.game_year, ca.lineup_hash, ca.game_id, ca.segment_id,
           greatest(
             (array_agg(ca.event_elapsed_seconds ORDER BY ca.id DESC) FILTER (WHERE ca.event_elapsed_seconds IS NOT NULL))[1] -
             (array_agg(ca.event_elapsed_seconds ORDER BY ca.id) FILTER (WHERE ca.event_elapsed_seconds IS NOT NULL))[1],
             0
           )::numeric AS stint_seconds
    FROM clutch_actions ca
    WHERE ca.time_ok
    GROUP BY ca.team_id, ca.game_year, ca.lineup_hash, ca.game_id, ca.segment_id
  ),
  -- Poss/pts per segment per type_lineup
  segment_stats AS (
    SELECT ca.team_id, ca.game_year, ca.credit_lineup_hash AS lineup_hash, ca.game_id, ca.type_lineup,
           ca.credit_segment_id AS segment_id,
           ca.credit_num_starters AS num_starters,
           SUM(ca.final_end_flag) AS total_poss,
           SUM(ca.team_score) AS total_pts,
           SUM(ca.fg2_made) AS fg2_made, SUM(ca.fg2_att) AS fg2_att,
           SUM(ca.fg3_made) AS fg3_made, SUM(ca.fg3_att) AS fg3_att
    FROM clutch_actions ca
    WHERE ca.event_ok
    GROUP BY ca.team_id, ca.game_year, ca.credit_lineup_hash, ca.game_id, ca.type_lineup, ca.credit_segment_id,
             ca.credit_num_starters
  ),
  lineup_totals AS (
    SELECT ss.team_id, ss.game_year, ss.lineup_hash, ss.type_lineup, ss.num_starters,
           SUM(ss.total_poss) AS total_poss,
           SUM(ss.total_pts) AS total_pts,
           SUM(ss.fg2_made) AS fg2_made, SUM(ss.fg2_att) AS fg2_att,
           SUM(ss.fg3_made) AS fg3_made, SUM(ss.fg3_att) AS fg3_att,
           NULL::numeric AS minutes
    FROM segment_stats ss
    GROUP BY ss.team_id, ss.game_year, ss.lineup_hash, ss.type_lineup, ss.num_starters
    -- Events and floor time are aggregated independently and stacked, never
    -- joined: a free throw credited to a lineup that has left the floor has no
    -- time row to match, and a joined read dropped it.
    UNION ALL
    SELECT st.team_id, st.game_year, st.lineup_hash, 'time', NULL,
           NULL, NULL, NULL, NULL, NULL, NULL,
           SUM(st.stint_seconds) / 60.0
    -- Every segment counts, with or without an offensive action in it.
    FROM segment_times st
    GROUP BY st.team_id, st.game_year, st.lineup_hash
  ),
  -- The group's OWN starters per game (full_rosters.starter) times its
  -- possessions in that game, as refresh_sub_lineups_stats stores them for the
  -- fast path. Counting the starters among all five on the floor let a 3-man
  -- group show 4.
  game_starters AS (
    SELECT fr.game_id, fr.team_id, ARRAY_AGG(DISTINCT fr.player_id) AS starter_ids
    FROM basketball_test.full_rosters fr
    WHERE fr.starter AND (p_game_year IS NULL OR fr.game_year = p_game_year)
    GROUP BY fr.game_id, fr.team_id
  ),
  sub_starters AS (
    SELECT si.team_id, si.game_year, si.sub_lineup_hash,
           SUM(ss.total_poss * (
             SELECT count(*) FROM unnest(si.player_ids) AS u(player_id)
             WHERE u.player_id = ANY(gs.starter_ids)
           )) AS starters_poss_num
    FROM sub_identity si
    JOIN segment_stats ss
      ON ss.team_id = si.team_id AND ss.game_year = si.game_year
     AND ss.lineup_hash = si.lineup_hash::text
    LEFT JOIN game_starters gs
      ON gs.game_id = ss.game_id AND gs.team_id = si.team_id
    GROUP BY si.team_id, si.game_year, si.sub_lineup_hash
  )
  SELECT
    si.team_id, si.sub_lineup_hash, si.num_lineup, si.player_ids, sls.player_names, sls.player_names_str,
    COALESCE(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'), 0)::int4,
    COALESCE(SUM(lt.total_pts)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4,
    ROUND(NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='offense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'),0)*100, 1),
    COALESCE(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'), 0)::int4,
    COALESCE(SUM(lt.total_pts)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4,
    ROUND(NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='defense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'),0)*100, 1),
    ROUND(
      (NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='offense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'),0)*100) -
      (NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='defense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'),0)*100), 1
    ) AS net_rtg,
    ROUND(COALESCE(SUM(lt.minutes), 0)::numeric, 1) AS minutes,
    ROUND(COALESCE(MAX(sst.starters_poss_num), 0)::numeric / NULLIF(SUM(lt.total_poss), 0), 2) AS num_starters,
    si.game_year,
    COALESCE(SUM(lt.fg2_made) FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg2_made,
    COALESCE(SUM(lt.fg2_att)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg2_att,
    COALESCE(SUM(lt.fg3_made) FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg3_made,
    COALESCE(SUM(lt.fg3_att)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg3_att,
    COALESCE(SUM(lt.fg2_made) FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg2_made,
    COALESCE(SUM(lt.fg2_att)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg2_att,
    COALESCE(SUM(lt.fg3_made) FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg3_made,
    COALESCE(SUM(lt.fg3_att)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg3_att
  FROM sub_identity si
  JOIN lineup_totals lt
    ON lt.team_id = si.team_id AND lt.game_year = si.game_year
    AND lt.lineup_hash = si.lineup_hash::text
  LEFT JOIN sub_starters sst
    ON sst.team_id = si.team_id AND sst.game_year = si.game_year
    AND sst.sub_lineup_hash = si.sub_lineup_hash
  LEFT JOIN basketball_test.sub_lineups_stats sls
    ON sls.team_id = si.team_id AND sls.sub_lineup_hash::text = si.sub_lineup_hash::text AND sls.game_year = si.game_year
  GROUP BY si.team_id, si.sub_lineup_hash, si.num_lineup, si.player_ids, sls.player_names, sls.player_names_str, si.game_year
  HAVING (COALESCE(SUM(lt.total_poss),0)) >= p_min_poss;

  ELSE
  -- ============================================================
  -- NON-CLUTCH PATH: Use pre-aggregated mv_lineup_totals_by_day
  -- ============================================================
  RETURN QUERY
  WITH
  schedule_ranked AS (
    SELECT
      fsr.game_id,
      fsr.team_id,
      fsr.game_year,
      ROW_NUMBER() OVER (
        PARTITION BY fsr.team_id, fsr.game_year
        ORDER BY fsr.game_date DESC NULLS LAST, fsr.game_id DESC
      ) AS rn_recent
    FROM basketball_test.final_schedule_mv fsr
    WHERE (p_game_year IS NULL OR fsr.game_year = p_game_year)
  ),
  games_base AS (
    SELECT fs.game_id, fs.team_id, fs.game_year, fs.opp_team_id, fs.is_home, fs.has_won
    FROM basketball_test.final_schedule_mv fs
    JOIN schedule_ranked sr
      ON sr.game_id = fs.game_id
     AND sr.team_id = fs.team_id
     AND sr.game_year = fs.game_year
    WHERE (p_game_year IS NULL OR fs.game_year = p_game_year)
      AND (p_start_date IS NULL OR fs.game_date >= p_start_date)
      AND (p_end_date   IS NULL OR fs.game_date <= p_end_date)
      AND (v_game_types IS NULL OR fs.game_type = ANY(v_game_types))
      AND (v_opp_ids    IS NULL OR fs.opp_team_id = ANY(v_opp_ids))
      AND (v_home_away = 'all' OR (v_home_away = 'home' AND fs.is_home) OR (v_home_away = 'away' AND NOT fs.is_home))
      AND (v_outcome = 'all'   OR (v_outcome = 'win' AND fs.has_won IS TRUE) OR (v_outcome = 'loss' AND fs.has_won IS FALSE))
      AND (p_min_gn IS NULL OR fs.gn >= p_min_gn)
      AND (p_max_gn IS NULL OR fs.gn <= p_max_gn)
      AND (p_last_n_games IS NULL OR sr.rn_recent <= p_last_n_games)
  ),
  games_ranked AS (
    SELECT gb.game_id, gb.team_id, gb.game_year,
           CASE WHEN v_opp_rank_side IN ('top', 'bottom') THEN
             CASE v_opp_rank_metric
               WHEN 'off' THEN r.rank_off_ppp
               WHEN 'def' THEN r.rank_def_ppp
               ELSE r.rank_net_rtg
             END
           ELSE NULL END AS opp_rank,
           CASE WHEN v_opp_rank_side = 'bottom' THEN
             MAX(CASE v_opp_rank_metric
                   WHEN 'off' THEN r.rank_off_ppp
                   WHEN 'def' THEN r.rank_def_ppp
                   ELSE r.rank_net_rtg
                 END) OVER (PARTITION BY gb.game_year)
           ELSE NULL END AS max_rank
    FROM games_base gb
    LEFT JOIN basketball_test.team_ppp_ratings_mv r
      ON r.game_year::integer = gb.game_year
      AND r.team_id::integer  = gb.opp_team_id
      AND v_opp_rank_side IN ('top', 'bottom')
  ),
  games_filtered AS (
    SELECT gr.game_id, gr.team_id, gr.game_year
    FROM games_ranked gr
    WHERE v_opp_rank_side = 'all' OR p_opp_rank_n IS NULL
       OR (v_opp_rank_side = 'top'    AND gr.opp_rank <= p_opp_rank_n)
       OR (v_opp_rank_side = 'bottom' AND gr.opp_rank >= (gr.max_rank - p_opp_rank_n + 1))
  ),
  sub_identity AS (
    SELECT s.team_id, s.game_year, s.sub_lineup_hash, s.player_ids, s.num_lineup, s.lineup_hash
    FROM basketball_test.sub_lineups s
    WHERE p_num_lineup IN (2,3,4) AND s.num_lineup = p_num_lineup
      AND (p_team_ids IS NULL OR s.team_id = ANY(p_team_ids))
      AND (p_game_year IS NULL OR s.game_year = p_game_year)
      AND (v_ids_norm IS NULL OR
           CASE WHEN NOT p_exact THEN s.player_ids @> v_ids_norm
                WHEN v_sel_cnt = s.num_lineup THEN s.player_ids @> v_ids_norm AND s.player_ids <@ v_ids_norm
                WHEN v_sel_cnt < s.num_lineup THEN s.player_ids @> v_ids_norm
                ELSE FALSE END)
      AND (v_off_norm IS NULL OR NOT (s.player_ids && v_off_norm))
    UNION ALL
    SELECT l.team_id, l.game_year, l.lineup_hash::text AS sub_lineup_hash,
           ARRAY_AGG(DISTINCT l.player_id ORDER BY l.player_id)::int4[] AS player_ids,
           5::int2 AS num_lineup, l.lineup_hash
    FROM basketball_test.lineups_lookup_on l
    WHERE p_num_lineup = 5
      AND (p_team_ids IS NULL OR l.team_id = ANY(p_team_ids))
      AND (p_game_year IS NULL OR l.game_year = p_game_year)
    GROUP BY l.team_id, l.game_year, l.lineup_hash
    HAVING cardinality(ARRAY_AGG(DISTINCT l.player_id)) = 5
      AND (v_ids_norm IS NULL OR
           CASE WHEN NOT p_exact THEN ARRAY_AGG(l.player_id) @> v_ids_norm
                WHEN cardinality(v_ids_norm) = 5 THEN ARRAY_AGG(l.player_id) @> v_ids_norm AND ARRAY_AGG(l.player_id) <@ v_ids_norm
                WHEN cardinality(v_ids_norm) < 5 THEN ARRAY_AGG(l.player_id) @> v_ids_norm
                ELSE FALSE END)
      AND (v_off_norm IS NULL OR NOT (ARRAY_AGG(l.player_id) && v_off_norm))
  ),
  lineup_game_totals AS (
    SELECT lt.team_id, lt.game_year, lt.lineup_hash, lt.game_id, lt.type_lineup, lt.num_starters,
           SUM(lt.total_poss) AS total_poss, SUM(lt.total_pts) AS total_pts,
           SUM(lt.fg2_made) AS fg2_made, SUM(lt.fg2_att) AS fg2_att,
           SUM(lt.fg3_made) AS fg3_made, SUM(lt.fg3_att) AS fg3_att,
           SUM(ROUND(lt.minutes * 60, 5)) AS total_seconds,
           SUM(ROUND(lt.minutes * 60, 5)) / 60.0 AS minutes
    FROM basketball_test.mv_lineup_totals_by_day lt
    LEFT JOIN games_filtered gf ON gf.game_id = lt.game_id AND gf.team_id = lt.team_id
    WHERE (p_game_year IS NULL OR lt.game_year = p_game_year)
      AND (v_use_starters_fast_path OR gf.game_id IS NOT NULL)
      -- The shortcut reads the table directly: keep it to the season, from its
      -- start (season_starts), as the Four Factors reader and the filtered path do.
      AND (NOT v_use_starters_fast_path OR EXISTS (SELECT 1 FROM basketball_test.season_starts ss
                                                    WHERE ss.game_year = lt.game_year AND lt.g_date >= ss.start_date))
      AND (COALESCE(p_num_starters_off_min, p_num_starters_off) IS NULL OR lt.num_starters >= COALESCE(p_num_starters_off_min, p_num_starters_off))
      AND (COALESCE(p_num_starters_off_max, p_num_starters_off) IS NULL OR lt.num_starters <= COALESCE(p_num_starters_off_max, p_num_starters_off))
      AND (COALESCE(p_num_starters_def_min, p_num_starters_def) IS NULL OR lt.opp_starters >= COALESCE(p_num_starters_def_min, p_num_starters_def))
      AND (COALESCE(p_num_starters_def_max, p_num_starters_def) IS NULL OR lt.opp_starters <= COALESCE(p_num_starters_def_max, p_num_starters_def))
    GROUP BY lt.team_id, lt.game_year, lt.lineup_hash, lt.game_id, lt.type_lineup, lt.num_starters
  ),
  lineup_totals AS (
    SELECT
      lgt.team_id,
      lgt.game_year,
      lgt.lineup_hash,
      lgt.type_lineup,
      lgt.num_starters,
      SUM(lgt.total_poss) AS total_poss,
      SUM(lgt.total_pts) AS total_pts,
      SUM(lgt.fg2_made) AS fg2_made,
      SUM(lgt.fg2_att) AS fg2_att,
      SUM(lgt.fg3_made) AS fg3_made,
      SUM(lgt.fg3_att) AS fg3_att,
      SUM(lgt.total_seconds) AS total_seconds,
      SUM(lgt.minutes) AS minutes
    FROM lineup_game_totals lgt
    GROUP BY lgt.team_id, lgt.game_year, lgt.lineup_hash, lgt.type_lineup, lgt.num_starters
  ),
  -- The group's OWN starters per game (full_rosters.starter) times its
  -- possessions in that game, as refresh_sub_lineups_stats stores them for the
  -- fast path. Counting the starters among all five on the floor let a 3-man
  -- group show 4.
  game_starters AS (
    SELECT fr.game_id, fr.team_id, ARRAY_AGG(DISTINCT fr.player_id) AS starter_ids
    FROM basketball_test.full_rosters fr
    WHERE fr.starter AND (p_game_year IS NULL OR fr.game_year = p_game_year)
    GROUP BY fr.game_id, fr.team_id
  ),
  sub_starters AS (
    SELECT si.team_id, si.game_year, si.sub_lineup_hash,
           SUM(lg.total_poss * (
             SELECT count(*) FROM unnest(si.player_ids) AS u(player_id)
             WHERE u.player_id = ANY(gs.starter_ids)
           )) AS starters_poss_num
    FROM sub_identity si
    JOIN lineup_game_totals lg
      ON lg.team_id = si.team_id AND lg.game_year = si.game_year
     AND lg.lineup_hash = si.lineup_hash::text
    LEFT JOIN game_starters gs
      ON gs.game_id = lg.game_id AND gs.team_id = si.team_id
    GROUP BY si.team_id, si.game_year, si.sub_lineup_hash
  )
  SELECT
    si.team_id, si.sub_lineup_hash, si.num_lineup, si.player_ids, sls.player_names, sls.player_names_str,
    COALESCE(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'), 0)::int4,
    COALESCE(SUM(lt.total_pts)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4,
    ROUND(NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='offense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'),0)*100, 1),
    COALESCE(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'), 0)::int4,
    COALESCE(SUM(lt.total_pts)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4,
    ROUND(NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='defense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'),0)*100, 1),
    ROUND(
      (NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='offense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='offense'),0)*100) -
      (NULLIF(SUM(lt.total_pts) FILTER (WHERE lt.type_lineup='defense'),0)::numeric / NULLIF(SUM(lt.total_poss) FILTER (WHERE lt.type_lineup='defense'),0)*100), 1
    ) AS net_rtg,
    -- Always from whole seconds. Summing per-game minutes (seconds / 60,
    -- cut to numeric's scale) lands a hair under a half-tenth boundary and
    -- rounds 0.1 below the unfiltered path for the same lineup.
    ROUND(
      COALESCE(SUM(lt.total_seconds) FILTER (WHERE lt.type_lineup = 'offense'), 0)::numeric / 60.0,
      1
    ) AS minutes,
    ROUND(COALESCE(MAX(sst.starters_poss_num), 0)::numeric / NULLIF(SUM(lt.total_poss), 0), 2) AS num_starters,
    si.game_year,
    COALESCE(SUM(lt.fg2_made) FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg2_made,
    COALESCE(SUM(lt.fg2_att)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg2_att,
    COALESCE(SUM(lt.fg3_made) FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg3_made,
    COALESCE(SUM(lt.fg3_att)  FILTER (WHERE lt.type_lineup='offense'), 0)::int4 AS off_fg3_att,
    COALESCE(SUM(lt.fg2_made) FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg2_made,
    COALESCE(SUM(lt.fg2_att)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg2_att,
    COALESCE(SUM(lt.fg3_made) FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg3_made,
    COALESCE(SUM(lt.fg3_att)  FILTER (WHERE lt.type_lineup='defense'), 0)::int4 AS def_fg3_att
  FROM sub_identity si
  JOIN lineup_totals lt
    ON lt.team_id = si.team_id AND lt.game_year = si.game_year
    AND lt.lineup_hash = si.lineup_hash::text
  LEFT JOIN sub_starters sst
    ON sst.team_id = si.team_id AND sst.game_year = si.game_year
    AND sst.sub_lineup_hash = si.sub_lineup_hash
  LEFT JOIN basketball_test.sub_lineups_stats sls
    ON sls.team_id = si.team_id AND sls.sub_lineup_hash::text = si.sub_lineup_hash::text AND sls.game_year = si.game_year
  GROUP BY si.team_id, si.sub_lineup_hash, si.num_lineup, si.player_ids, sls.player_names, sls.player_names_str, si.game_year
  HAVING (COALESCE(SUM(lt.total_poss),0)) >= p_min_poss;

  END IF;
END;
$function$
;
