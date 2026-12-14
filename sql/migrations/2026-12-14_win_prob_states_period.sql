-- win_prob_states(): a possession belongs to the period it ENDS in, and starts
-- at its first row of that period.
--
-- It was read off the possession's first row. A rebound or assist logged after
-- a quarter's last possession end opens the next possession in event order, so
-- the next quarter's first possession took the old quarter's label and its
-- clock (00:00) instead of the new quarter's full time: 228 of 504 Israeli
-- quarter starts in 2026-27 (2026-12-14). Rows left over from the earlier
-- period no longer open it: a period that closes without a possession end
-- (EuroLeague game 842, Q3) keeps its points out of the next one's first score.
-- Only last_period and poss differ from 2026-11-24_win_probability_v2.sql; the
-- signature and grants stay.
-- Apply with scripts/apply_nightly_fixes_2026_12_14.R.

CREATE OR REPLACE FUNCTION basketball_test.win_prob_states(p_league text, p_game_ids integer[])
RETURNS TABLE (
  game_id integer,
  season text,
  possession_no integer,
  is_final boolean,
  period integer,
  seconds_left numeric,
  home_team_id integer,
  away_team_id integer,
  home_has_ball boolean,
  home_score numeric,
  away_score numeric,
  neutral boolean,
  home_won boolean,
  home_prior_net numeric,
  home_prior_poss numeric,
  away_prior_net numeric,
  away_prior_poss numeric,
  home_prior_games integer,
  away_prior_games integer
)
LANGUAGE sql
STABLE
SET plan_cache_mode = force_custom_plan
AS $function$
  WITH games AS (
    SELECT f.game_id AS gid, f.game_year::text AS season_key, f.game_date AS gdate,
           f.team_id AS home_id, f.opp_team_id AS away_id, f.has_won AS won, f.game_type = 35 AS is_neutral
      FROM basketball_test.final_schedule_mv f
     WHERE p_league = 'il' AND f.is_home AND (p_game_ids IS NULL OR f.game_id = ANY (p_game_ids))
    UNION ALL
    SELECT f.game_id, f.competition || ' ' || f.game_year, f.game_date,
           f.team_id, f.opp_team_id, f.has_won, COALESCE(s.phase = 'FF', FALSE)
      FROM euroleague.final_schedule f
      JOIN euroleague.schedule s ON s.game_id = f.game_id
     WHERE p_league = 'euro' AND f.is_home AND (p_game_ids IS NULL OR f.game_id = ANY (p_game_ids))
  ), events AS (
    SELECT d.game_id AS gid, d.id::numeric AS ord, d.team_id AS tid, d.quarter AS per,
           d.end_game_seconds_remaining::numeric AS secs,
           COALESCE(d.team_score, 0)::numeric AS pts, COALESCE(d.final_end_poss, FALSE) AS pend
      FROM basketball_test.df_pts_poss_lineups_longer_mv d
      JOIN games g ON g.gid = d.game_id
     WHERE p_league = 'il' AND d.type_lineup = 'offense'
    UNION ALL
    SELECT r.game_id, r.source_event_order::numeric, r.team_id, r.period,
           CASE WHEN r.period <= 4 THEN 2400 - r.elapsed_seconds
                ELSE 2400 + 300 * (r.period - 4) - r.elapsed_seconds END::numeric,
           COALESCE(r.points, 0)::numeric, COALESCE(r.final_end_poss, FALSE)
      FROM euroleague.ribbon_events_v r
      JOIN games g ON g.gid = r.game_id
     WHERE p_league = 'euro' AND r.type_lineup = 'offense'
  ), team_games AS (
    SELECT t.game_id AS gid, t.team_id AS tid, f.game_year::text AS season_key, f.game_date AS gdate,
           (t.pts - o.pts)::numeric AS net, t.off_poss::numeric AS poss
      FROM basketball_test.team_metrics_by_game_mv t
      JOIN basketball_test.team_metrics_by_game_mv o ON o.game_id = t.game_id AND o.team_id <> t.team_id
      JOIN basketball_test.final_schedule_mv f ON f.game_id = t.game_id AND f.team_id = t.team_id
     WHERE p_league = 'il' AND f.game_type = 5
    UNION ALL
    SELECT t.gid, t.tid, f.competition || ' ' || f.game_year, f.game_date, (t.pts - o.pts)::numeric, t.poss::numeric
      FROM (SELECT x.game_id AS gid, x.team_id AS tid, sum(x.off_pts) AS pts, sum(x.off_poss) AS poss
              FROM euroleague.team_four_factors_by_game x GROUP BY x.game_id, x.team_id) t
      JOIN (SELECT x.game_id AS gid, x.team_id AS tid, sum(x.off_pts) AS pts
              FROM euroleague.team_four_factors_by_game x GROUP BY x.game_id, x.team_id) o
        ON o.gid = t.gid AND o.tid <> t.tid
      JOIN euroleague.final_schedule f ON f.game_id = t.gid AND f.team_id = t.tid
      JOIN euroleague.schedule s ON s.game_id = t.gid
     WHERE p_league = 'euro' AND s.phase = 'RS'
  ), running AS (
    SELECT e.gid, e.ord, e.tid, e.per, e.secs, e.pend,
           sum(e.pend::int) OVER w - e.pend::int AS pnum,
           sum(CASE WHEN e.tid = g.home_id THEN e.pts ELSE 0 END) OVER w
             - CASE WHEN e.tid = g.home_id THEN e.pts ELSE 0 END AS h_before,
           sum(CASE WHEN e.tid = g.away_id THEN e.pts ELSE 0 END) OVER w
             - CASE WHEN e.tid = g.away_id THEN e.pts ELSE 0 END AS a_before
      FROM events e
      JOIN games g ON g.gid = e.gid
    WINDOW w AS (PARTITION BY e.gid ORDER BY e.ord, e.tid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  ), last_period AS (
    SELECT r.gid, r.pnum, max(r.per) AS per FROM running r GROUP BY r.gid, r.pnum
  ), poss AS (
    SELECT r.gid, r.pnum, max(r.per) AS per,
           (array_agg(r.tid ORDER BY r.ord DESC, r.tid DESC))[1] AS offense_id,
           (array_agg(r.h_before ORDER BY r.ord, r.tid))[1] AS h0,
           (array_agg(r.a_before ORDER BY r.ord, r.tid))[1] AS a0,
           (array_agg(r.secs ORDER BY r.ord DESC, r.tid DESC))[1] AS end_secs
      FROM running r
      JOIN last_period l ON l.gid = r.gid AND l.pnum = r.pnum AND l.per = r.per
     GROUP BY r.gid, r.pnum
    HAVING bool_or(r.pend)
  ), timed AS (
    SELECT p.*,
           lag(p.end_secs) OVER x AS prev_end,
           lag(p.per) OVER x AS prev_per,
           row_number() OVER x AS n
      FROM poss p
    WINDOW x AS (PARTITION BY p.gid ORDER BY p.pnum)
  ), finals AS (
    SELECT e.gid,
           max(e.per) AS per,
           sum(CASE WHEN e.tid = g.home_id THEN e.pts ELSE 0 END) AS h_final,
           sum(CASE WHEN e.tid = g.away_id THEN e.pts ELSE 0 END) AS a_final
      FROM events e
      JOIN games g ON g.gid = e.gid
     GROUP BY e.gid
  ), rows_ AS (
    SELECT t.gid, t.n::int AS n, FALSE AS final_row, t.per,
           CASE WHEN t.prev_per IS NULL OR t.prev_per <> t.per
                THEN CASE WHEN t.per <= 4 THEN 2400 - 600 * (t.per - 1) ELSE 300 END
                ELSE t.prev_end END::numeric AS secs_left,
           (t.offense_id = g.home_id) AS home_ball, t.h0, t.a0
      FROM timed t
      JOIN games g ON g.gid = t.gid
    UNION ALL
    SELECT f.gid, (SELECT count(*) FROM timed t WHERE t.gid = f.gid)::int + 1, TRUE, f.per, 0::numeric,
           NULL::boolean, f.h_final, f.a_final
      FROM finals f
  )
  SELECT g.gid, g.season_key, x.n, x.final_row, x.per, x.secs_left,
         g.home_id, g.away_id, x.home_ball, x.h0, x.a0, g.is_neutral, g.won,
         COALESCE(hp.net, 0), COALESCE(hp.poss, 0), COALESCE(ap.net, 0), COALESCE(ap.poss, 0),
         COALESCE(hp.n, 0)::int, COALESCE(ap.n, 0)::int
    FROM rows_ x
    JOIN games g ON g.gid = x.gid
    LEFT JOIN LATERAL (SELECT sum(tg.net) AS net, sum(tg.poss) AS poss, count(*) AS n FROM team_games tg
                        WHERE tg.tid = g.home_id AND tg.season_key = g.season_key AND tg.gdate < g.gdate) hp ON TRUE
    LEFT JOIN LATERAL (SELECT sum(tg.net) AS net, sum(tg.poss) AS poss, count(*) AS n FROM team_games tg
                        WHERE tg.tid = g.away_id AND tg.season_key = g.season_key AND tg.gdate < g.gdate) ap ON TRUE
   ORDER BY g.gid, x.n
$function$;
