-- compute_player_traditional_stats(p_game_years): the rows of basketball_test.player_traditional_stats_mv.
--
-- The single definition of that table (refreshed by refresh_player_traditional_stats_for_games()).
-- Rows are per player-season (every aggregate groups by game_year), so one
-- season's rows can be rebuilt alone. NULL = every season.
-- Since 2026-12-22 it adds up basketball_test.player_traditional_by_game
-- (scripts/apply_player_trad_stats_sum.R proved the rows identical); before
-- that it re-read every play of the season.
-- The return type grew the player rating's columns (pir, value, lev_value) on
-- 2026-12-25 and nine whole counts (ts_att ... plus_minus) on 2027-01-02.
DROP FUNCTION IF EXISTS basketball_test.compute_player_traditional_stats(int4[]);

CREATE OR REPLACE FUNCTION basketball_test.compute_player_traditional_stats(p_game_years int4[])
RETURNS TABLE (game_year integer, team_id integer, player_id integer, team_name text, firstname text, lastname text, player_name text, gp integer, poss_on_floor integer, minutes numeric(10,1), pts integer, reb integer, oreb integer, dreb integer, ast integer, stl integer, blk integer, dfl integer, tov integer, fgm integer, fga integer, "3pm" integer, "3pa" integer, ftm integer, fta integer, fg_pct numeric, tp_pct numeric, ft_pct numeric, efg numeric, ts numeric, usg_pct numeric, pir numeric, value numeric, lev_value numeric, ts_att integer, pf integer, fd integer, tov_live integer, fgm_ast integer, starts integer, dbl_dbl integer, dunks integer, plus_minus integer)
LANGUAGE plpgsql
STABLE
SET plan_cache_mode = force_custom_plan
AS $function$
#variable_conflict use_column
BEGIN
  RETURN QUERY
   WITH facts AS (
           -- Summed from the per-game table, which the nightly load fills
           -- first: re-reading a season of plays held 260k rows in one shared
           -- step and wrote ~115 MB of temp files at the server's work_mem
           -- (2026-12-22). Per-game counts add up: a free-throw trip and a
           -- possession belong to one game, and minutes are rounded once,
           -- from the season's seconds.
           -- The season starts at its first regular-season game: the
           -- pre-season Winner Cup is left out (season_starts).
           SELECT f.*, pc.is_starter, pc.plus_minus, pc.dunks, pc.tov_live, pc.fgm_ast
             FROM basketball_test.player_traditional_by_game f
             LEFT JOIN basketball_test.player_game_counts pc
               ON pc.game_id = f.game_id AND pc.team_id = f.team_id AND pc.player_id = f.player_id
             JOIN basketball_test.schedule s ON s.game_id = f.game_id
             JOIN basketball_test.season_starts ss
               ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
            WHERE p_game_years IS NULL OR f.game_year = ANY (p_game_years)
          ), box_totals AS (
           SELECT f.game_year,
              f.team_id,
              f.player_id,
              sum(f.pts)::numeric AS pts,
              sum(f.oreb) AS oreb,
              sum(f.dreb) AS dreb,
              sum(f.ast) AS ast,
              sum(f.stl) AS stl,
              sum(f.blk) AS blk,
              sum(f.dfl) AS dfl,
              sum(f.tov) AS tov,
              sum(f.fgm) AS fgm,
              sum(f.fga) AS fga,
              sum(f."3pm") AS "3pm",
              sum(f."3pa") AS "3pa",
              sum(f.ftm) AS ftm,
              sum(f.fta) AS fta,
              sum(f.player_ts_poss_count) AS ts_poss_count,
              sum(f.pf) AS pf,
              sum(f.fd) AS fd,
              sum(f.blka) AS blka,
              sum(f.used_poss)::integer AS used_poss,
              sum(f.val_raw) AS val_raw,
              sum(f.lev_raw) AS lev_raw,
              coalesce(sum(f.tov_live), 0) AS tov_live,
              coalesce(sum(f.fgm_ast), 0) AS fgm_ast,
              count(*) FILTER (WHERE f.is_starter) AS starts,
              count(*) FILTER (WHERE ((f.pts >= 10)::int + (f.reb >= 10)::int + (f.ast >= 10)::int + (f.stl >= 10)::int + (f.blk >= 10)::int) >= 2) AS dbl_dbl,
              sum(f.dunks) AS dunks,
              sum(f.plus_minus) AS plus_minus
             FROM facts f
            GROUP BY f.game_year, f.team_id, f.player_id
           HAVING bool_or(f.has_actor_stats)
          ), team_game AS (
           SELECT f.game_year,
              f.game_id,
              f.team_id,
              max(f.team_ts_poss_count) AS team_ts_poss_count,
              max(f.team_tov) AS team_tov,
              max(f.team_poss) AS team_poss
             FROM facts f
            GROUP BY f.game_year, f.game_id, f.team_id
          ), team_usage_totals AS (
           SELECT tg.game_year,
              tg.team_id,
              sum(tg.team_ts_poss_count) AS team_ts_poss_count,
              sum(tg.team_tov) AS team_tov
             FROM team_game tg
            GROUP BY tg.game_year, tg.team_id
          ), team_possession_totals AS (
           SELECT tg.game_year,
              tg.team_id,
              sum(tg.team_poss) AS team_poss
             FROM team_game tg
            GROUP BY tg.game_year, tg.team_id
          ), usage_totals AS (
           SELECT f.game_year,
              f.team_id,
              f.player_id,
              sum(f.gp) AS gp,
              sum(f.poss_on_floor) AS poss_on_floor
             FROM facts f
            GROUP BY f.game_year, f.team_id, f.player_id
          ), minutes_totals AS (
           SELECT f.game_year,
              f.team_id,
              f.player_id,
              round(sum(f.seconds_on_floor) / 60.0, 1) AS minutes
             FROM facts f
            GROUP BY f.game_year, f.team_id, f.player_id
          ), rating_const AS (
           -- the player rating's league-season constants, no clutch window
           SELECT y.game_year, c.k_val, c.k_lev, c.n, c.u
             FROM (SELECT DISTINCT bt0.game_year FROM box_totals bt0) y
             CROSS JOIN LATERAL basketball_test.player_rating_constants(y.game_year) c
          ), roster_names AS (
           SELECT fr.game_year,
              fr.team_id,
              fr.player_id,
              max(fr.team_name) AS team_name,
              min(NULLIF(regexp_replace(TRIM(BOTH FROM COALESCE(fr.firstname, ''::text)), '\\s*\\.\\s*'::text, '.'::text, 'g'::text), ''::text)) AS firstname,
              min(NULLIF(regexp_replace(TRIM(BOTH FROM COALESCE(fr.lastname, ''::text)), '\\s*\\.\\s*'::text, '.'::text, 'g'::text), ''::text)) AS lastname,
              TRIM(BOTH FROM (COALESCE(min(NULLIF(regexp_replace(TRIM(BOTH FROM COALESCE(fr.firstname, ''::text)), '\\s*\\.\\s*'::text, '.'::text, 'g'::text), ''::text)), ''::text) || ' '::text) || COALESCE(min(NULLIF(regexp_replace(TRIM(BOTH FROM COALESCE(fr.lastname, ''::text)), '\\s*\\.\\s*'::text, '.'::text, 'g'::text), ''::text)), ''::text)) AS player_name
             FROM basketball_test.full_rosters fr
            WHERE p_game_years IS NULL OR fr.game_year = ANY (p_game_years)
            GROUP BY fr.game_year, fr.team_id, fr.player_id
          )
   SELECT bt.game_year,
      bt.team_id,
      bt.player_id,
      rn.team_name,
      rn.firstname,
      rn.lastname,
      rn.player_name,
      COALESCE(ut.gp, 0::bigint)::integer AS gp,
      COALESCE(ut.poss_on_floor, 0::bigint)::integer AS poss_on_floor,
      COALESCE(mt.minutes, 0::numeric)::numeric(10,1) AS minutes,
      bt.pts::integer AS pts,
      (bt.oreb + bt.dreb)::integer AS reb,
      bt.oreb::integer AS oreb,
      bt.dreb::integer AS dreb,
      bt.ast::integer AS ast,
      bt.stl::integer AS stl,
      bt.blk::integer AS blk,
      bt.dfl::integer AS dfl,
      bt.tov::integer AS tov,
      bt.fgm::integer AS fgm,
      bt.fga::integer AS fga,
      bt."3pm"::integer AS "3pm",
      bt."3pa"::integer AS "3pa",
      bt.ftm::integer AS ftm,
      bt.fta::integer AS fta,
          CASE
              WHEN bt.fga > 0 THEN round(bt.fgm::numeric / bt.fga::numeric * 100::numeric, 1)
              ELSE NULL::numeric
          END AS fg_pct,
          CASE
              WHEN bt."3pa" > 0 THEN round(bt."3pm"::numeric / bt."3pa"::numeric * 100::numeric, 1)
              ELSE NULL::numeric
          END AS tp_pct,
          CASE
              WHEN bt.fta > 0 THEN round(bt.ftm::numeric / bt.fta::numeric * 100::numeric, 1)
              ELSE NULL::numeric
          END AS ft_pct,
          CASE
              WHEN bt.fga > 0 THEN round((bt.fgm::numeric + 0.5 * bt."3pm"::numeric) / bt.fga::numeric * 100::numeric, 1)
              ELSE NULL::numeric
          END AS efg,
          CASE
              WHEN bt.ts_poss_count > 0 THEN round(bt.pts / (2 * bt.ts_poss_count)::numeric * 100::numeric, 1)
              ELSE NULL::numeric
          END AS ts,
          CASE
              WHEN (bt.ts_poss_count + bt.tov) > 0 AND (tut.team_ts_poss_count + tut.team_tov) > 0 AND COALESCE(ut.poss_on_floor, 0::bigint) > 0 AND COALESCE(tpt.team_poss, 0::bigint) > 0 THEN round(100.0 * (bt.ts_poss_count + bt.tov)::numeric * tpt.team_poss::numeric / NULLIF((tut.team_ts_poss_count + tut.team_tov)::numeric * ut.poss_on_floor::numeric, 0::numeric), 1)
              ELSE NULL::numeric
          END AS usg_pct,
      (bt.pts + bt.oreb + bt.dreb + bt.ast + bt.stl + bt.blk + bt.fd - (bt.fga - bt.fgm) - (bt.fta - bt.ftm) - bt.tov - bt.blka - bt.pf)::numeric AS pir,
      round(rf.value::numeric, 1) AS value,
      round(rf.lev_value::numeric, 1) AS lev_value,
      bt.ts_poss_count::integer AS ts_att,
      bt.pf::integer AS pf,
      bt.fd::integer AS fd,
      bt.tov_live::integer AS tov_live,
      bt.fgm_ast::integer AS fgm_ast,
      bt.starts::integer AS starts,
      bt.dbl_dbl::integer AS dbl_dbl,
      bt.dunks::integer AS dunks,
      bt.plus_minus::integer AS plus_minus
     FROM box_totals bt
       LEFT JOIN team_usage_totals tut ON tut.game_year = bt.game_year AND tut.team_id = bt.team_id
       LEFT JOIN usage_totals ut ON ut.game_year = bt.game_year AND ut.team_id = bt.team_id AND ut.player_id = bt.player_id
       LEFT JOIN team_possession_totals tpt ON tpt.game_year = bt.game_year AND tpt.team_id = bt.team_id
       LEFT JOIN minutes_totals mt ON mt.game_year = bt.game_year AND mt.team_id = bt.team_id AND mt.player_id = bt.player_id
       LEFT JOIN roster_names rn ON rn.game_year = bt.game_year AND rn.team_id = bt.team_id AND rn.player_id = bt.player_id
       LEFT JOIN rating_const rc ON rc.game_year = bt.game_year
       CROSS JOIN LATERAL basketball_test.player_rating_finish(bt.val_raw, bt.lev_raw, bt.used_poss,
                                                               COALESCE(ut.poss_on_floor, 0)::integer,
                                                               rc.k_val, rc.k_lev, rc.n, rc.u) rf
    WHERE COALESCE(ut.gp, 0::bigint) > 0 OR COALESCE(ut.poss_on_floor, 0::bigint) > 0 OR COALESCE(mt.minutes, 0::numeric) > 0::numeric
    ORDER BY bt.game_year DESC, bt.pts DESC, rn.team_name, rn.lastname, rn.firstname;
END;
$function$;
