-- 070_team_floor_seconds.sql
--
-- EUROLEAGUE SHADOW SCHEMA. A team's measured floor time per game and starters
-- split is stored once (user, 2026-12-21), in
-- team_four_factors_by_game.floor_seconds, and every non-clutch reader of team
-- minutes sums it. Until now each reader added up lineup rows for itself, and
-- they had drifted: Game Logs summed `seconds` (measured, the contract's
-- Minutes) while get_team_minutes_pergame and get_team_traditional_pergame
-- summed `action_span_seconds` (first to last play of a stint, the clutch
-- definition), about 1% short, so Team Ratings' pace was about 1% high.
--
-- Clutch windows are unchanged. The refresh now reads lineup_totals_by_game, so
-- the load must write that table first (postgres_backend.py): release that
-- change before applying this file. Dry run and apply:
-- scripts/apply_070_team_floor_seconds.py. Rollback: 070_team_floor_seconds_before.sql.

ALTER TABLE euroleague.team_four_factors_by_game ADD COLUMN IF NOT EXISTS floor_seconds numeric;

UPDATE euroleague.team_four_factors_by_game f
   SET floor_seconds = l.seconds
  FROM (SELECT game_id, team_id, own_starters, opp_starters, sum(seconds) AS seconds
          FROM euroleague.lineup_totals_by_game WHERE type_lineup = 'offense'
         GROUP BY 1, 2, 3, 4) l
 WHERE l.game_id = f.game_id AND l.team_id = f.team_id
   AND l.own_starters = f.own_starters AND l.opp_starters = f.opp_starters;

ALTER TABLE euroleague.team_four_factors_by_game ALTER COLUMN floor_seconds SET NOT NULL;

CREATE OR REPLACE FUNCTION euroleague.refresh_team_four_factors_by_game_for_games(game_ids bigint[])
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  inserted_count bigint := 0;
BEGIN
  IF game_ids IS NULL OR array_length(game_ids, 1) IS NULL THEN
    DELETE FROM euroleague.team_four_factors_by_game;
  ELSE
    DELETE FROM euroleague.team_four_factors_by_game WHERE game_id = ANY(game_ids);
  END IF;

  INSERT INTO euroleague.team_four_factors_by_game (
    game_id, team_id, game_year, own_starters, opp_starters,
    off_pts, off_poss, off_ts_poss, off_oreb, off_oreb_opp, off_tov,
    off_fta, off_fga, off_fgm, off_fg3m,
    def_pts, def_poss, def_ts_poss, def_oreb, def_oreb_opp, def_tov,
    def_fta, def_fga, def_fgm, def_fg3m, def_steals,
    derivation_version,
    off_fg3a, off_ftm, def_fg3a, def_ftm, floor_seconds
  )
  SELECT
    atc.game_id,
    atc.team_id,
    s.season::smallint,
    atc.credit_own_starters,
    atc.credit_opp_starters,
    coalesce(sum(atc.points) FILTER (WHERE atc.type_lineup = 'offense'), 0)::numeric,
    coalesce(sum(atc.possession_flag) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.ts_possessions) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.orebounds) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.oreb_opportunities) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.turnovers) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.ft_attempts) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.fga) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.fgm) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.fg3_made) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.points) FILTER (WHERE atc.type_lineup = 'defense'), 0)::numeric,
    coalesce(sum(atc.possession_flag) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.ts_possessions) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.orebounds) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.oreb_opportunities) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.turnovers) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.ft_attempts) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.fga) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.fgm) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.fg3_made) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum(atc.steals) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    'actions-v1',
    coalesce(sum(atc.fg3_att) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum((atc.play_type = 'FTM')::int) FILTER (WHERE atc.type_lineup = 'offense'), 0)::bigint,
    coalesce(sum(atc.fg3_att) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    coalesce(sum((atc.play_type = 'FTM')::int) FILTER (WHERE atc.type_lineup = 'defense'), 0)::bigint,
    -- Time follows the floor (R6): the lineups' own starters, not the credited
    -- ones the events above are grouped by.
    coalesce((SELECT sum(l.seconds) FROM euroleague.lineup_totals_by_game l
               WHERE l.game_id = atc.game_id AND l.team_id = atc.team_id AND l.type_lineup = 'offense'
                 AND l.own_starters = atc.credit_own_starters AND l.opp_starters = atc.credit_opp_starters), 0)
  FROM euroleague.action_team_context_actions atc
  JOIN euroleague.schedule s ON s.game_id = atc.game_id
 WHERE game_ids IS NULL OR atc.game_id = ANY(game_ids)
 GROUP BY atc.game_id, atc.team_id, s.season,
          atc.credit_own_starters, atc.credit_opp_starters;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;

  -- Floor time under starters no event is credited to keeps a row of its own,
  -- with no events (none exists as of 2026-12-21).
  INSERT INTO euroleague.team_four_factors_by_game (
    game_id, team_id, game_year, own_starters, opp_starters,
    off_pts, off_poss, off_ts_poss, off_oreb, off_oreb_opp, off_tov,
    off_fta, off_fga, off_fgm, off_fg3m,
    def_pts, def_poss, def_ts_poss, def_oreb, def_oreb_opp, def_tov,
    def_fta, def_fga, def_fgm, def_fg3m, def_steals,
    off_fg3a, off_ftm, def_fg3a, def_ftm, derivation_version, floor_seconds
  )
  SELECT l.game_id, l.team_id, l.game_year, l.own_starters, l.opp_starters,
         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
         'actions-v1', sum(l.seconds)
    FROM euroleague.lineup_totals_by_game l
   WHERE l.type_lineup = 'offense' AND (game_ids IS NULL OR l.game_id = ANY(game_ids))
     AND NOT EXISTS (SELECT 1 FROM euroleague.team_four_factors_by_game f
                      WHERE f.game_id = l.game_id AND f.team_id = l.team_id
                        AND f.own_starters = l.own_starters AND f.opp_starters = l.opp_starters)
   GROUP BY 1, 2, 3, 4, 5
  HAVING sum(l.seconds) > 0;

  -- The lineup rows must be written first: a team-game without floor time
  -- means the load ran the two refreshes in the wrong order.
  IF EXISTS (SELECT 1 FROM euroleague.team_four_factors_by_game f
              WHERE game_ids IS NULL OR f.game_id = ANY(game_ids)
              GROUP BY f.game_id, f.team_id HAVING sum(f.floor_seconds) <= 0) THEN
    RAISE EXCEPTION 'team floor time missing: run refresh_lineup_totals_by_game first';
  END IF;

  RETURN inserted_count;
END;
$function$;

CREATE OR REPLACE FUNCTION euroleague.get_team_minutes_pergame(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer, p_num_starters_off_min integer DEFAULT NULL::integer, p_num_starters_off_max integer DEFAULT NULL::integer, p_num_starters_def_min integer DEFAULT NULL::integer, p_num_starters_def_max integer DEFAULT NULL::integer)
 RETURNS TABLE(team_id bigint, minutes numeric)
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
  SELECT sr.game_id, sr.team_id
  FROM schedule_ranked sr CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id = sr.opp_team_id
  WHERE (p_start_date IS NULL OR sr.game_date >= p_start_date)
    AND (p_end_date IS NULL OR sr.game_date <= p_end_date)
    AND (n.team_ids IS NULL OR sr.team_id = ANY(n.team_ids))
    AND (n.phases IS NULL OR sr.phase = ANY(n.phases))
    AND (n.opp_ids IS NULL OR sr.opp_team_id = ANY(n.opp_ids))
    AND (n.home_away = 'all' OR n.home_away = 'home' AND sr.is_home
      OR n.home_away = 'away' AND NOT sr.is_home)
    AND (n.outcome = 'all' OR n.outcome = 'win' AND sr.has_won
      OR n.outcome = 'loss' AND NOT sr.has_won)
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR n.rank_side = 'top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END <= p_opp_rank_n
      OR n.rank_side = 'bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END
        > r.team_count - p_opp_rank_n)
    AND (p_min_gn IS NULL OR sr.round_number >= p_min_gn)
    AND (p_max_gn IS NULL OR sr.round_number <= p_max_gn)
    AND (p_last_n_games IS NULL OR sr.team_game_rank <= p_last_n_games)
)
SELECT f.team_id, round(sum(f.floor_seconds) / 60.0, 3)::numeric AS minutes
FROM euroleague.team_four_factors_by_game f
JOIN games_filtered g USING (game_id, team_id)
WHERE f.game_year = p_game_year
  AND (p_num_starters_off_min IS NULL OR f.own_starters >= p_num_starters_off_min)
  AND (p_num_starters_off_max IS NULL OR f.own_starters <= p_num_starters_off_max)
  AND (p_num_starters_def_min IS NULL OR f.opp_starters >= p_num_starters_def_min)
  AND (p_num_starters_def_max IS NULL OR f.opp_starters <= p_num_starters_def_max)
GROUP BY f.team_id
$function$;

CREATE OR REPLACE FUNCTION euroleague.get_team_traditional_pergame(p_competition text, p_game_year integer, p_start_date date DEFAULT NULL::date, p_end_date date DEFAULT NULL::date, p_team_ids_csv text DEFAULT NULL::text, p_phase_csv text DEFAULT NULL::text, p_opp_ids_csv text DEFAULT NULL::text, p_home_away text DEFAULT 'all'::text, p_outcome text DEFAULT 'all'::text, p_opp_rank_side text DEFAULT NULL::text, p_opp_rank_n integer DEFAULT NULL::integer, p_opp_rank_metric text DEFAULT NULL::text, p_min_gn integer DEFAULT NULL::integer, p_max_gn integer DEFAULT NULL::integer, p_last_n_games integer DEFAULT NULL::integer, p_side text DEFAULT 'offense'::text)
 RETURNS TABLE(team_id bigint, team_name text, gp integer, poss_on_floor integer, minutes numeric, pts integer, reb integer, oreb integer, dreb integer, ast integer, stl integer, blk integer, dfl integer, tov integer, fgm integer, fga integer, "2pm" integer, "2pa" integer, "3pm" integer, "3pa" integer, ftm integer, fta integer, fg_pct numeric, two_pct numeric, tp_pct numeric, ft_pct numeric, efg numeric, ts numeric)
 LANGUAGE sql
 STABLE SECURITY DEFINER
 SET search_path TO 'pg_catalog', 'euroleague', 'public'
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
WITH normalized AS (
  SELECT coalesce(nullif(btrim(p_competition),''),'E') competition,
    CASE WHEN nullif(btrim(p_team_ids_csv),'') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_team_ids_csv,'\s+','','g'),',')::bigint[] END team_ids,
    CASE WHEN nullif(btrim(p_phase_csv),'') IS NULL THEN NULL::text[]
      ELSE string_to_array(p_phase_csv,',') END phases,
    CASE WHEN nullif(btrim(p_opp_ids_csv),'') IS NULL THEN NULL::bigint[]
      ELSE string_to_array(regexp_replace(p_opp_ids_csv,'\s+','','g'),',')::bigint[] END opp_ids,
    coalesce(nullif(btrim(p_home_away),''),'all') home_away,
    coalesce(nullif(btrim(p_outcome),''),'all') outcome,
    nullif(btrim(p_opp_rank_side),'') rank_side,
    coalesce(nullif(btrim(p_opp_rank_metric),''),'net') rank_metric,
    p_side = 'defense' AS defense
), schedule_ranked AS (
  SELECT fs.*,row_number() OVER(
    PARTITION BY fs.team_id ORDER BY fs.game_date DESC,fs.game_id DESC) team_game_rank
  FROM euroleague.final_schedule_mv fs CROSS JOIN normalized n
  WHERE fs.competition=n.competition AND fs.game_year=p_game_year
), opponent_ranks AS (
  SELECT r.team_id,r.off_rank,r.def_rank,r.net_rank,count(*) OVER() team_count
  FROM euroleague.team_ppp_ratings_mv r CROSS JOIN normalized n
  WHERE r.competition=n.competition AND r.game_year=p_game_year
), games_filtered AS MATERIALIZED (
  -- box_team_id is whose box line this game contributes: the team's own on
  -- the offence side, the opponent's on the defence side.
  SELECT sr.game_id,sr.team_id,sr.team_name,
    CASE WHEN n.defense THEN sr.opp_team_id ELSE sr.team_id END box_team_id
  FROM schedule_ranked sr CROSS JOIN normalized n
  LEFT JOIN opponent_ranks r ON r.team_id=sr.opp_team_id
  WHERE (p_start_date IS NULL OR sr.game_date>=p_start_date)
    AND (p_end_date IS NULL OR sr.game_date<=p_end_date)
    AND (n.team_ids IS NULL OR sr.team_id=ANY(n.team_ids))
    AND (n.phases IS NULL OR sr.phase=ANY(n.phases))
    AND (n.opp_ids IS NULL OR sr.opp_team_id=ANY(n.opp_ids))
    AND (n.home_away='all' OR (n.home_away='home' AND sr.is_home)
      OR (n.home_away='away' AND NOT sr.is_home))
    AND (n.outcome='all' OR (n.outcome='win' AND sr.has_won)
      OR (n.outcome='loss' AND NOT sr.has_won))
    AND (n.rank_side IS NULL OR p_opp_rank_n IS NULL
      OR (n.rank_side='top' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END<=p_opp_rank_n)
      OR (n.rank_side='bottom' AND CASE n.rank_metric WHEN 'off' THEN r.off_rank
        WHEN 'def' THEN r.def_rank ELSE r.net_rank END>r.team_count-p_opp_rank_n))
    AND (p_min_gn IS NULL OR sr.round_number>=p_min_gn)
    AND (p_max_gn IS NULL OR sr.round_number<=p_max_gn)
    AND (p_last_n_games IS NULL OR sr.team_game_rank<=p_last_n_games)
    -- Only games with play-by-play facts, as get_team_ratings_pergame and
    -- get_team_minutes_pergame count them: a game whose play-by-play failed
    -- QA has a box score but no possessions or floor time, and keeping its box
    -- would inflate per-75 and per-40. (E 2025 game 246, U 2025 493/549/650.)
    AND EXISTS (SELECT 1 FROM euroleague.team_four_factors_by_game t
                WHERE t.game_id=sr.game_id AND t.team_id=sr.team_id)
), box AS (
  SELECT g.team_id,max(g.team_name) team_name,count(DISTINCT g.game_id)::integer gp,
    sum(f.pts) pts,sum(f.reb) reb,sum(f.oreb) oreb,sum(f.dreb) dreb,
    sum(f.ast) ast,sum(f.stl) stl,sum(f.blk) blk,sum(f.tov) tov,
    sum(f.fg2m) fg2m,sum(f.fg2a) fg2a,sum(f.fg3m) fg3m,sum(f.fg3a) fg3a,
    sum(f.ftm) ftm,sum(f.fta) fta
  FROM games_filtered g
  JOIN euroleague.player_traditional_by_game f
    ON f.game_id=g.game_id AND f.team_id=g.box_team_id
  WHERE f.competition=(SELECT competition FROM normalized)
    AND f.game_year=p_game_year
  GROUP BY g.team_id
), team_credit AS (
  -- Team rebounds and team turnovers: play-by-play rows with no player, on
  -- the box team's own perspective (offensive rebounds and turnovers on its
  -- offense rows, defensive rebounds on its defense rows), as in
  -- get_team_traditional_direct.
  SELECT g.team_id,
    count(*) FILTER(WHERE a.play_type='O' AND a.type_lineup='offense') oreb,
    count(*) FILTER(WHERE a.play_type='D' AND a.type_lineup='defense') dreb,
    coalesce(sum(a.turnovers) FILTER(WHERE a.type_lineup='offense'),0) tov
  FROM games_filtered g
  JOIN euroleague.player_stats_actions_by_game a
    ON a.game_id=g.game_id AND a.team_id=g.box_team_id
  WHERE a.action_player_id IS NULL
  GROUP BY g.team_id
), usage AS (
  SELECT g.team_id,
    sum(CASE WHEN n.defense THEN f.def_poss ELSE f.off_poss END) poss,
    sum(CASE WHEN n.defense THEN f.def_ts_poss ELSE f.off_ts_poss END) ts_poss,
    round(sum(f.floor_seconds)/60.0,1) minutes
  FROM games_filtered g
  JOIN euroleague.team_four_factors_by_game f
    ON f.game_id=g.game_id AND f.team_id=g.team_id
  CROSS JOIN normalized n
  WHERE f.game_year=p_game_year
  GROUP BY g.team_id
)
SELECT b.team_id,b.team_name,b.gp,
  coalesce(u.poss,0)::integer,coalesce(u.minutes,0)::numeric,
  b.pts::integer,
  (b.reb+coalesce(tc.oreb,0)+coalesce(tc.dreb,0))::integer,
  (b.oreb+coalesce(tc.oreb,0))::integer,(b.dreb+coalesce(tc.dreb,0))::integer,
  b.ast::integer,b.stl::integer,b.blk::integer,NULL::integer,
  (b.tov+coalesce(tc.tov,0))::integer,
  (b.fg2m+b.fg3m)::integer,(b.fg2a+b.fg3a)::integer,
  b.fg2m::integer,b.fg2a::integer,b.fg3m::integer,b.fg3a::integer,
  b.ftm::integer,b.fta::integer,
  round(100*(b.fg2m+b.fg3m)/nullif(b.fg2a+b.fg3a,0),1),
  round(100*b.fg2m/nullif(b.fg2a,0),1),
  round(100*b.fg3m/nullif(b.fg3a,0),1),
  round(100*b.ftm/nullif(b.fta,0),1),
  round(100*(b.fg2m+1.5*b.fg3m)/nullif(b.fg2a+b.fg3a,0),1),
  round(100*b.pts/nullif(2*u.ts_poss,0),1)
FROM box b
LEFT JOIN team_credit tc ON tc.team_id=b.team_id
LEFT JOIN usage u ON u.team_id=b.team_id
ORDER BY b.pts DESC,coalesce(u.minutes,0) DESC,b.team_name
$function$;
