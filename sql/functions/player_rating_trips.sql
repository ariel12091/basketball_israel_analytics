-- player_rating_trips(league, game): the free-throw trips and team fouls of a
-- game, for the player rating's pending-trip and bonus terms
-- (docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md).
-- The one owner of how a trip and a team foul are recognised: the rating walk
-- (player_rating_plays) and the constants fit (scripts/fit_rating_play_constants.R)
-- both read it.
--
-- One row per free throw (kind 'freeThrow') and per foul (kind 'foul').
--   trip_id   the trip a free throw belongs to, or the trip a foul awards: the
--             free throws' parent (the foul, or the made shot of an and-one);
--             NULL for a free throw whose parent is neither (a feed gap)
--   ft_pos, ft_n   position in the trip and its size (free throws)
--   ft_class  first (a personal trip's non-last), last, and1, special
--             (unsportsmanlike / disqualifying: the ball is kept), tech
--   foul_team_id   the fouler's team (fouls)
--   per_group      1-4, overtime counted with Q4 (FIBA team fouls)
--   team_fouls_before   counted fouls of that team in the period group before
--                       this one, in walk order
--   counts_as_team_foul a player's foul that is not a technical
--   awards_trip    the foul awards free throws
--   shot_recorded  a shot by the fouled team within 2 s before the foul
--   per            the period (overtime 5, 6...)
--   defensive      not an offensive foul, and the fouler is not on the team
--                  with the ball (fouls)
--
-- TWIN: the act and roster CTEs are copied verbatim from player_rating_plays.sql
-- (scripts/apply_rating_trips.R gate walk_trips_agree compares them).
CREATE OR REPLACE FUNCTION basketball_test.player_rating_trips(p_league text, p_game_id integer)
 RETURNS TABLE(action_id bigint, kind text, trip_id bigint, ft_pos integer, ft_n integer, ft_class text,
               made boolean, foul_team_id integer, per_group integer, team_fouls_before integer,
               counts_as_team_foul boolean, awards_trip boolean, shot_recorded boolean, t double precision,
               per integer, defensive boolean)
 LANGUAGE sql
 STABLE
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
  WITH
  -- The game's actions, one row per action (offence perspective, or no
  -- perspective; EuroLeague from euroleague.wpa_actions_v, already in this shape). id, parent, period, seconds left, kind fields, player, and
  -- the team with the ball on the row (the offence).
  act AS (
    (SELECT DISTINCT ON (d.id) d.id::bigint AS id, d.parent_action_id::bigint AS pid,
           d.quarter AS per, d.end_game_seconds_remaining::double precision AS t,
           d.type, d.parameters_type AS ptype, d.parameters_made AS made,
           d.parameters_points AS points, NULLIF(d.player_id, 0) AS player, d.team_id AS off_id
      FROM basketball_test.df_pts_poss_lineups_longer_mv d
     WHERE p_league = 'il' AND d.game_id = p_game_id
       AND (d.type_lineup = 'offense' OR d.type_lineup IS NULL)
     ORDER BY d.id, (d.type_lineup = 'offense') DESC)
    UNION ALL
    SELECT w.id, w.pid, w.per, w.t, w.type, w.ptype, w.made, w.points, NULLIF(w.player, 0), w.off_id
      FROM euroleague.wpa_actions_v w
     WHERE p_league = 'euro' AND w.game_id = p_game_id
  ),
  -- Each player's team in this game.
  roster AS (
    SELECT DISTINCT l.player_id AS player, l.team_id AS tid
      FROM basketball_test.lineups_lookup l
     WHERE p_league = 'il' AND l.game_id = p_game_id
    UNION
    SELECT r.player_id::integer, r.team_id
      FROM euroleague.full_rosters r
     WHERE p_league = 'euro' AND r.game_id = p_game_id
  ),
  fouls AS (
    SELECT a.id, a.pid, a.per, a.t, a.ptype, a.player, a.off_id, r.tid,
           (a.player IS NOT NULL AND r.tid IS NOT NULL AND coalesce(a.ptype, '') !~* 'technical') AS counted,
           coalesce(a.ptype, '') ~* 'technical' AS technical,
           coalesce(a.ptype, '') ~* 'unsportsmanlike|disqualif' AS special
      FROM act a LEFT JOIN roster r ON r.player = a.player
     WHERE a.type = 'foul'
  ),
  -- The made shots free throws hang off (and-ones), and the foul that awarded
  -- each: the foul whose parent is the shot, else the first foul at the shot's
  -- clock by the other team (EuroLeague does not link the foul to the shot).
  and1_shot AS (
    SELECT DISTINCT s.id, s.off_id, s.t FROM act s JOIN act f ON f.pid = s.id AND f.type = 'freeThrow'
     WHERE s.type = 'shot' AND s.made = 'made'
  ),
  and1_foul AS (
    SELECT DISTINCT ON (s.id) s.id AS shot_id, f.id AS foul_id
      FROM and1_shot s JOIN fouls f
        ON f.pid = s.id OR (f.t = s.t AND f.tid IS DISTINCT FROM s.off_id AND f.id > s.id)
     ORDER BY s.id, (f.pid = s.id) DESC NULLS LAST, f.id
  ),
  fts AS (
    SELECT a.id, a.t, a.per, a.made = 'made' AS made,
           CASE WHEN f.id IS NOT NULL OR s.id IS NOT NULL THEN a.pid END AS trip_id,
           row_number() OVER (PARTITION BY a.pid ORDER BY a.id)::int AS ft_pos,
           count(*) OVER (PARTITION BY a.pid)::int AS ft_n,
           CASE WHEN f.technical THEN 'tech'
                WHEN f.special THEN 'special'
                WHEN s.id IS NOT NULL AND EXISTS (SELECT 1 FROM fouls u JOIN and1_foul af ON af.foul_id = u.id
                                                   WHERE af.shot_id = s.id AND u.special) THEN 'special'
                WHEN s.id IS NOT NULL THEN 'and1'
                WHEN a.id = max(a.id) OVER (PARTITION BY a.pid) THEN 'last'
                ELSE 'first' END AS ft_class
      FROM act a
      LEFT JOIN fouls f ON f.id = a.pid
      LEFT JOIN and1_shot s ON s.id = a.pid
     WHERE a.type = 'freeThrow'
  ),
  foul_rows AS (
    SELECT f.id, f.t, f.per, f.tid, least(f.per, 4) AS per_group, f.counted,
           -- an offensive foul: the feed's own type, or (Israeli) the fouler's
           -- turnover at the same clock right after it
           (f.tid IS DISTINCT FROM f.off_id AND coalesce(f.ptype, '') !~* 'offensive'
            AND NOT EXISTS (SELECT 1 FROM act u WHERE u.type = 'turnover' AND u.player = f.player
                              AND u.t = f.t AND u.id > f.id AND u.id <= f.id + 5)) AS defensive,
           coalesce(af.shot_id, CASE WHEN EXISTS (SELECT 1 FROM fts x WHERE x.trip_id = f.id) THEN f.id END) AS trip_id,
           (count(*) FILTER (WHERE f.counted) OVER (PARTITION BY f.tid, least(f.per, 4)
              ORDER BY coalesce(f.pid, f.id), f.id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))::int AS before_n,
           EXISTS (SELECT 1 FROM act s WHERE s.type = 'shot' AND s.off_id = f.off_id AND s.id < f.id
                     AND f.tid IS DISTINCT FROM f.off_id AND s.t - f.t BETWEEN 0 AND 2) AS shot_recorded
      FROM fouls f LEFT JOIN and1_foul af ON af.foul_id = f.id
  )
  SELECT x.id, 'freeThrow', x.trip_id, x.ft_pos, x.ft_n, x.ft_class, x.made,
         NULL::int, NULL::int, NULL::int, NULL::boolean, NULL::boolean, NULL::boolean, x.t, x.per, NULL::boolean
    FROM fts x
  UNION ALL
  SELECT r.id, 'foul', r.trip_id, NULL, NULL, NULL, NULL, r.tid, r.per_group,
         CASE WHEN r.tid IS NOT NULL THEN r.before_n END, r.counted, r.trip_id IS NOT NULL, r.shot_recorded, r.t, r.per, r.defensive
    FROM foul_rows r
   ORDER BY 1
$function$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_trips(text, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION basketball_test.player_rating_trips(text, integer) TO service_role;
