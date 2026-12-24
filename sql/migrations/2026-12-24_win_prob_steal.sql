-- Win probability: the ball after a steal (docs/superpowers/specs/2026-12-24-win-prob-steal-design.md).
--
-- A possession that starts right after the other team turned the ball over
-- with a steal recorded scores more than an ordinary one (Israeli 2025-26:
-- 1.32 points against 1.107). The model gets that input and one constant:
--   win_prob_model.steal_value  points of margin the ball is worth, beyond
--                               ball_value, to the team that stole it; fitted
--                               with sigma, c and b by scripts/fit_win_probability.R.
--   win_prob_states.after_steal the possession starts right after a stolen
--                               turnover, in the same period.
--   win_prob_value()            margin + b x ball + steal_value x ball when after_steal.
-- game_win_probability() and player_wpa_plays() read the same flag and value,
-- so Gameflow's line, runs, the chat and player WPA agree (rule 4). In player
-- WPA the value lasts from the stolen turnover to the next play.
--
-- Existing fits get steal_value 0, so until a fit with a steal value is active
-- every number is unchanged: scripts/apply_win_prob_steal.R proves it.
-- win_prob_states, win_prob_value and wpa_state_value change their columns or
-- arguments, so they are dropped and created; their EXECUTE grant to
-- app_readonly is restored here (sql/security/enable_readonly_rls.sql lists
-- them by name, so a security re-apply keeps them).
--
-- Built on 2026-12-21_win_prob_states_one_game.sql (live since 2026-12-21).

ALTER TABLE basketball_test.win_prob_model
  ADD COLUMN IF NOT EXISTS steal_value double precision NOT NULL DEFAULT 0; -- points of margin the ball is worth, beyond ball_value, right after a steal

DROP FUNCTION basketball_test.win_prob_states(text, integer[]);
DROP FUNCTION basketball_test.wpa_state_value(basketball_test.win_prob_model, double precision, integer, double precision, double precision, double precision);
DROP FUNCTION basketball_test.win_prob_value(basketball_test.win_prob_model, double precision, integer, double precision, double precision);

-- P(home wins) = Phi((margin + b x ball [+ steal_value x ball after a steal] + mu x t / 2400)
--                    / (sigma x sqrt((t + c) / 2400))), ball +1 home, -1 away, 0 nobody.
CREATE FUNCTION basketball_test.win_prob_value(
  m basketball_test.win_prob_model, p_margin double precision, p_ball integer, p_after_steal boolean,
  p_seconds_left double precision, p_mu double precision)
RETURNS double precision
LANGUAGE sql
IMMUTABLE
AS $function$
  SELECT 0.5 * erfc(-((p_margin + m.ball_value * p_ball
                       + CASE WHEN p_after_steal THEN m.steal_value * p_ball ELSE 0 END
                       + p_mu * p_seconds_left / 2400)
                      / (m.sigma * sqrt((p_seconds_left + m.c_seconds) / 2400))) / sqrt(2.0))
$function$;

-- A state's value for player WPA: a loose ball is mixed by the rebound rate (a
-- loose ball is never right after a steal); at the game's end, the result.
CREATE FUNCTION basketball_test.wpa_state_value(
  m basketball_test.win_prob_model, p_margin double precision, p_ball integer,
  p_loose_rate double precision, p_after_steal boolean, p_seconds_left double precision, p_mu double precision)
RETURNS double precision
LANGUAGE sql
IMMUTABLE
AS $function$
  SELECT CASE WHEN p_seconds_left <= 0 THEN
                CASE WHEN p_margin > 0 THEN 1.0 WHEN p_margin < 0 THEN 0.0 ELSE 0.5 END
              WHEN p_loose_rate IS NULL THEN
                basketball_test.win_prob_value(m, p_margin, p_ball, p_after_steal, p_seconds_left, p_mu)
              ELSE p_loose_rate * basketball_test.win_prob_value(m, p_margin, p_ball, FALSE, p_seconds_left, p_mu)
                   + (1 - p_loose_rate) * basketball_test.win_prob_value(m, p_margin, -p_ball, FALSE, p_seconds_left, p_mu) END
$function$;

CREATE FUNCTION basketball_test.win_prob_states(p_league text, p_game_ids integer[])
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
  away_prior_games integer,
  after_steal boolean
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
      FROM games g
     CROSS JOIN LATERAL (SELECT v.* FROM euroleague.ribbon_events_v v
                          WHERE v.game_id = g.gid AND v.type_lineup = 'offense' OFFSET 0) r
     WHERE p_league = 'euro'
  ), stolen AS (
    -- Turnovers with a steal: the steal row hangs off the turnover (Israeli
    -- parent_action_id; EuroLeague the pairing euroleague.wpa_actions_v makes,
    -- the same one player_wpa_plays() credits).
    SELECT DISTINCT d.game_id AS gid, d.parent_action_id::numeric AS ord
      FROM basketball_test.df_pts_poss_lineups_longer_mv d
      JOIN games g ON g.gid = d.game_id
     WHERE p_league = 'il' AND d.type = 'steal' AND d.parent_action_id IS NOT NULL
    UNION
    SELECT g.gid, w.pid::numeric
      FROM games g
     CROSS JOIN LATERAL (SELECT v.pid FROM euroleague.wpa_actions_v v
                          WHERE v.game_id = g.gid AND v.type = 'steal' AND v.pid IS NOT NULL OFFSET 0) w
     WHERE p_league = 'euro'
  ), euro_prior AS (
    SELECT DISTINCT f.game_id AS gid
      FROM games g
      JOIN euroleague.final_schedule f
        ON f.competition || ' ' || f.game_year = g.season_key AND f.team_id IN (g.home_id, g.away_id) AND f.game_date < g.gdate
     WHERE p_league = 'euro'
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
              FROM euroleague.team_four_factors_by_game x
             WHERE x.game_id IN (SELECT e.gid FROM euro_prior e) GROUP BY x.game_id, x.team_id) t
      JOIN (SELECT x.game_id AS gid, x.team_id AS tid, sum(x.off_pts) AS pts
              FROM euroleague.team_four_factors_by_game x
             WHERE x.game_id IN (SELECT e.gid FROM euro_prior e) GROUP BY x.game_id, x.team_id) o
        ON o.gid = t.gid AND o.tid <> t.tid
      JOIN euroleague.final_schedule f ON f.game_id = t.gid AND f.team_id = t.tid
      JOIN euroleague.schedule s ON s.game_id = t.gid
     WHERE p_league = 'euro' AND s.phase = 'RS'
  ), running AS (
    SELECT e.gid, e.ord, e.tid, e.per, e.secs, e.pend,
           e.pend AND sl.ord IS NOT NULL AS pend_steal,
           sum(e.pend::int) OVER w - e.pend::int AS pnum,
           sum(CASE WHEN e.tid = g.home_id THEN e.pts ELSE 0 END) OVER w
             - CASE WHEN e.tid = g.home_id THEN e.pts ELSE 0 END AS h_before,
           sum(CASE WHEN e.tid = g.away_id THEN e.pts ELSE 0 END) OVER w
             - CASE WHEN e.tid = g.away_id THEN e.pts ELSE 0 END AS a_before
      FROM events e
      JOIN games g ON g.gid = e.gid
      LEFT JOIN stolen sl ON sl.gid = e.gid AND sl.ord = e.ord
    WINDOW w AS (PARTITION BY e.gid ORDER BY e.ord, e.tid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  ), last_period AS (
    SELECT r.gid, r.pnum, max(r.per) AS per FROM running r GROUP BY r.gid, r.pnum
  ), poss AS (
    SELECT r.gid, r.pnum, max(r.per) AS per,
           (array_agg(r.tid ORDER BY r.ord DESC, r.tid DESC))[1] AS offense_id,
           (array_agg(r.h_before ORDER BY r.ord, r.tid))[1] AS h0,
           (array_agg(r.a_before ORDER BY r.ord, r.tid))[1] AS a0,
           (array_agg(r.secs ORDER BY r.ord DESC, r.tid DESC))[1] AS end_secs,
           bool_or(r.pend_steal) AS ends_steal
      FROM running r
      JOIN last_period l ON l.gid = r.gid AND l.pnum = r.pnum AND l.per = r.per
     GROUP BY r.gid, r.pnum
    HAVING bool_or(r.pend)
  ), timed AS (
    SELECT p.*,
           lag(p.end_secs) OVER x AS prev_end,
           lag(p.per) OVER x AS prev_per,
           lag(p.ends_steal) OVER x AS prev_steal,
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
           (t.offense_id = g.home_id) AS home_ball, t.h0, t.a0,
           COALESCE(t.prev_steal AND t.prev_per = t.per, FALSE) AS after_steal
      FROM timed t
      JOIN games g ON g.gid = t.gid
    UNION ALL
    SELECT f.gid, (SELECT count(*) FROM timed t WHERE t.gid = f.gid)::int + 1, TRUE, f.per, 0::numeric,
           NULL::boolean, f.h_final, f.a_final, FALSE
      FROM finals f
  )
  SELECT g.gid, g.season_key, x.n, x.final_row, x.per, x.secs_left,
         g.home_id, g.away_id, x.home_ball, x.h0, x.a0, g.is_neutral, g.won,
         COALESCE(hp.net, 0), COALESCE(hp.poss, 0), COALESCE(ap.net, 0), COALESCE(ap.poss, 0),
         COALESCE(hp.n, 0)::int, COALESCE(ap.n, 0)::int, x.after_steal
    FROM rows_ x
    JOIN games g ON g.gid = x.gid
    LEFT JOIN LATERAL (SELECT sum(tg.net) AS net, sum(tg.poss) AS poss, count(*) AS n FROM team_games tg
                        WHERE tg.tid = g.home_id AND tg.season_key = g.season_key AND tg.gdate < g.gdate) hp ON TRUE
    LEFT JOIN LATERAL (SELECT sum(tg.net) AS net, sum(tg.poss) AS poss, count(*) AS n FROM team_games tg
                        WHERE tg.tid = g.away_id AND tg.season_key = g.season_key AND tg.gdate < g.gdate) ap ON TRUE
   ORDER BY g.gid, x.n
$function$;

CREATE OR REPLACE FUNCTION basketball_test.game_win_probability(p_league text, p_game_id integer)
 RETURNS TABLE(possession_no integer, is_final boolean, period integer, seconds_left numeric, home_team_id integer, away_team_id integer, home_has_ball boolean, home_score numeric, away_score numeric, home_win_probability double precision, fit_id integer)
 LANGUAGE sql
 STABLE
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
  SELECT s.possession_no, s.is_final, s.period, s.seconds_left, s.home_team_id, s.away_team_id,
         s.home_has_ball, s.home_score, s.away_score,
         CASE WHEN s.is_final THEN CASE WHEN s.home_won THEN 1.0 ELSE 0.0 END
              ELSE basketball_test.win_prob_value(
                     m, (s.home_score - s.away_score)::double precision,
                     CASE WHEN s.possession_no = 1 THEN 0 WHEN s.home_has_ball THEN 1 ELSE -1 END,
                     s.after_steal, s.seconds_left::double precision,
                     basketball_test.win_prob_mu(m, p_league, s.neutral, s.home_prior_net, s.home_prior_poss,
                                                 s.away_prior_net, s.away_prior_poss,
                                                 s.home_prior_games, s.away_prior_games)) END,
         m.fit_id
    FROM basketball_test.win_prob_states(p_league, ARRAY[p_game_id]) s
   CROSS JOIN basketball_test.win_prob_model m
   WHERE m.active
   ORDER BY s.possession_no
$function$;

CREATE OR REPLACE FUNCTION basketball_test.player_wpa_plays(p_league text, p_game_id integer)
 RETURNS TABLE(seq integer, action_id bigint, period integer, seconds_left numeric, team_id integer, player_id integer, line text, kind text, wpa double precision)
 LANGUAGE sql
 STABLE
 SET plan_cache_mode TO 'force_custom_plan'
AS $function$
  WITH model AS (
    SELECT m FROM basketball_test.win_prob_model m WHERE m.active
  ), game AS (
    SELECT s.home_team_id AS home_id, s.away_team_id AS away_id,
           basketball_test.win_prob_mu(md.m, p_league, s.neutral, s.home_prior_net, s.home_prior_poss,
                                       s.away_prior_net, s.away_prior_poss,
                                       s.home_prior_games, s.away_prior_games) AS mu
      FROM basketball_test.win_prob_states(p_league, ARRAY[p_game_id]) s
     CROSS JOIN model md
     WHERE s.possession_no = 1
  ),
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
  -- Each team's credited lineup on each action (rule 6: events follow credit).
  floor5 AS (
    SELECT DISTINCT d.id::bigint AS id, d.team_id AS tid, l.player_id AS player
      FROM basketball_test.df_pts_poss_lineups_longer_mv d
      JOIN basketball_test.lineups_lookup l
        ON l.game_id = d.game_id AND l.lineup_hash = d.credit_lineup_hash AND l.is_on_verdict = 1
     WHERE p_league = 'il' AND d.game_id = p_game_id
       AND d.type_lineup IN ('offense', 'defense')
    UNION ALL
    SELECT f.id, f.team_id, f.player_id
      FROM euroleague.wpa_floor_v f
     WHERE p_league = 'euro' AND f.game_id = p_game_id
  ),
  -- The partner of a play: the first steal of a turnover, block of a shot,
  -- player fouled of a foul.
  partner AS (
    SELECT DISTINCT ON (a.pid, a.type) a.pid, a.type, a.player, r.tid
      FROM act a
      JOIN roster r ON r.player = a.player
     WHERE a.type IN ('steal', 'block', 'foul-drawn') AND a.player IS NOT NULL
     ORDER BY a.pid, a.type, a.id
  ),
  -- The passer of a made shot: the first assist on it, by a teammate other
  -- than the scorer (checked in eff).
  assister AS (
    SELECT DISTINCT ON (a.pid) a.pid, a.player
      FROM act a
     WHERE a.type = 'assist' AND a.player IS NOT NULL AND a.pid IS NOT NULL
     ORDER BY a.pid, a.id
  ),
  ft_last AS (
    SELECT a.pid, max(a.id) AS last_id FROM act a WHERE a.type = 'freeThrow' GROUP BY a.pid
  ),
  -- Fouls whose free throws keep the ball (SPECIAL_FOUL_WORDS,
  -- etl/possession_rules.R), by the id a free throw can hang off: the foul, or
  -- the made shot an unsportsmanlike foul belongs to.
  special_foul AS (
    SELECT x.ft_pid, bool_and(x.technical) AS technical
      FROM (SELECT a.id AS ft_pid, a.ptype ~* 'technical' AS technical
              FROM act a WHERE a.type = 'foul' AND a.ptype ~* 'technical|unsportsmanlike|disqualif'
            UNION ALL
            SELECT a.pid, FALSE
              FROM act a JOIN act s ON s.id = a.pid AND s.type = 'shot'
             WHERE a.type = 'foul' AND a.ptype ~* 'unsportsmanlike|disqualif') x
     GROUP BY x.ft_pid
  ),
  -- The plays, in the order the spike walks them: by parent (or own id), then id.
  plays AS (
    SELECT row_number() OVER (ORDER BY coalesce(a.pid, a.id), a.id)::int AS seq, a.*,
           coalesce(a.pid, a.id) AS pkey
      FROM act a
     WHERE a.type IN ('shot', 'freeThrow', 'rebound', 'turnover', 'foul')
  ),
  -- What each play does: points scored (home and away), who has the ball after
  -- it (side +1 home / -1 away; loose_rate set for a loose ball; NULL side =
  -- unchanged), the acting side, the partner, and its kind.
  eff AS (
    SELECT p.seq, p.id, p.per, p.t, p.player,
           CASE WHEN p.off_id = g.home_id THEN 1 ELSE -1 END AS off_side,
           CASE WHEN p.type = 'shot' AND p.made = 'made' THEN p.points
                WHEN p.type = 'freeThrow' AND p.made = 'made' THEN 1 ELSE 0 END AS pts,
           CASE WHEN p.type = 'shot' AND p.made = 'made' THEN
                  CASE WHEN EXISTS (SELECT 1 FROM plays z WHERE z.pkey = p.pkey AND z.id > p.id
                                      AND z.type IN ('foul', 'freeThrow')) THEN 1 ELSE -1 END
                WHEN p.type = 'shot' THEN 1
                WHEN p.type = 'freeThrow' AND sf.technical THEN NULL
                WHEN p.type = 'freeThrow' AND sf.ft_pid IS NOT NULL THEN 1
                WHEN p.type = 'freeThrow' THEN
                  CASE WHEN p.id <> fl.last_id THEN 1 WHEN p.made = 'made' THEN -1 ELSE 1 END
                WHEN p.type = 'rebound' THEN CASE WHEN p.ptype = 'offensive' THEN 1 ELSE -1 END
                WHEN p.type = 'turnover' THEN -1
                WHEN p.type = 'foul' AND pd.player IS NOT NULL THEN
                  CASE WHEN pd.tid = p.off_id THEN 1 ELSE -1 END
           END AS ball_rel,  -- relative to the offence
           CASE WHEN p.type = 'shot' AND p.made <> 'made' THEN 6654.0 / 21381
                WHEN p.type = 'freeThrow' AND p.id = fl.last_id AND p.made <> 'made' AND sf.ft_pid IS NULL THEN 156.0 / 1172
           END AS loose_rate,
           CASE WHEN p.type = 'rebound' THEN CASE WHEN p.ptype = 'offensive' THEN 1 ELSE -1 END
                WHEN ra.tid IS NULL THEN 1
                WHEN ra.tid = p.off_id THEN 1 ELSE -1 END AS actor_rel,
           CASE p.type WHEN 'turnover' THEN ps.player WHEN 'shot' THEN pb.player WHEN 'foul' THEN pd.player END AS partner,
           -- a turnover with a steal: the ball after it is worth the steal value
           -- more to the team that stole it, until the next play
           (p.type = 'turnover' AND ps.player IS NOT NULL) AS stolen,
           -- The passer's share of an assisted made shot; the scorer keeps the rest.
           CASE WHEN rp.tid = ra.tid AND pa.player <> p.player THEN pa.player END AS assister,
           CASE WHEN rp.tid = ra.tid AND pa.player <> p.player THEN 1.0::double precision / 3 ELSE 0 END AS assist_share,
           CASE p.type WHEN 'turnover' THEN 'steal' WHEN 'shot' THEN 'block' WHEN 'foul' THEN 'foul drawn' END AS partner_kind,
           CASE p.type
             WHEN 'shot' THEN p.points || 'pt ' || p.made
             WHEN 'freeThrow' THEN 'free throw ' || p.made
             WHEN 'rebound' THEN coalesce(p.ptype, '') || ' rebound'
             ELSE p.type END AS kind
      FROM plays p
     CROSS JOIN game g
      LEFT JOIN ft_last fl ON fl.pid = p.pid
      LEFT JOIN roster ra ON ra.player = p.player
      LEFT JOIN special_foul sf ON sf.ft_pid = p.pid AND p.type = 'freeThrow'
      LEFT JOIN partner ps ON ps.pid = p.id AND ps.type = 'steal' AND p.type = 'turnover'
                          AND ps.tid <> coalesce(ra.tid, p.off_id)
      LEFT JOIN partner pb ON pb.pid = p.id AND pb.type = 'block' AND p.type = 'shot'
                          AND pb.tid <> coalesce(ra.tid, p.off_id)
      LEFT JOIN partner pd ON pd.pid = p.id AND pd.type = 'foul-drawn' AND p.type = 'foul'
                          AND pd.tid IS DISTINCT FROM ra.tid
      LEFT JOIN assister pa ON pa.pid = p.id AND p.type = 'shot' AND p.made = 'made'
      LEFT JOIN roster rp ON rp.player = pa.player
  ),
  -- Score before and after each play (home minus away), and the ball after it
  -- as an absolute side, carried forward over plays that leave it unchanged.
  run AS (
    SELECT e.*,
           sum(e.pts * e.off_side) OVER w - e.pts * e.off_side AS margin_before,
           sum(e.pts * e.off_side) OVER w AS margin_after,
           e.ball_rel * e.off_side AS ball_set,
           e.actor_rel * e.off_side AS actor_side,
           first_value(e.off_side) OVER (PARTITION BY e.per ORDER BY e.seq) AS period_ball,
           max(CASE WHEN e.ball_rel IS NOT NULL THEN e.seq END)
             OVER (PARTITION BY e.per ORDER BY e.seq ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS ball_from,
           lag(e.t) OVER (PARTITION BY e.per ORDER BY e.seq) AS t_prev,
           coalesce(lag(e.stolen) OVER (PARTITION BY e.per ORDER BY e.seq), FALSE) AS stolen_before,
           row_number() OVER (PARTITION BY e.per ORDER BY e.seq) AS k,
           row_number() OVER (PARTITION BY e.per ORDER BY e.seq DESC) AS k_last
      FROM eff e
    WINDOW w AS (ORDER BY e.seq)
  ),
  st AS (
    SELECT r.*,
           coalesce(b.ball_set, r.period_ball) AS ball_before,
           CASE WHEN b.ball_set IS NOT NULL THEN b.loose_rate END AS loose_before,
           coalesce(r.ball_set, b.ball_set, r.period_ball) AS ball_after,
           CASE WHEN r.ball_set IS NOT NULL THEN r.loose_rate
                WHEN b.ball_set IS NOT NULL THEN b.loose_rate END AS loose_after,
           CASE WHEN r.per <= 4 THEN 2400 - 600 * (r.per - 1) ELSE 300 END::double precision AS t_start,
           CASE WHEN r.per <= 4 THEN 2400 - 600 * r.per ELSE 0 END::double precision AS t_end
      FROM run r
      LEFT JOIN run b ON b.seq = r.ball_from
  ),
  -- The value at every point the walk needs, home's side.
  v AS (
    SELECT s.*,
           basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.stolen_before, s.t, g.mu) AS v_before,
           basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.stolen, s.t, g.mu) AS v_after,
           CASE WHEN s.k = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, 0, NULL, FALSE, s.t_start, g.mu) END AS v_start_nobody,
           CASE WHEN s.k = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, s.period_ball, NULL, FALSE, s.t_start, g.mu) END AS v_start_ball,
           CASE WHEN s.k > 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.stolen_before, s.t_prev, g.mu) END AS v_before_at_prev,
           CASE WHEN s.k_last = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.stolen, s.t_end, g.mu) END AS v_end
      FROM st s CROSS JOIN model md CROSS JOIN game g
  ),
  -- Home-side swings that no player owns.
  unowned AS (
    -- the clock between plays of a period, and from a period's start to its first play
    SELECT v.seq, v.id, v.per, v.t, 'clock'::text AS line, 'clock'::text AS kind,
           v.v_before - coalesce(v.v_before_at_prev, v.v_start_ball) AS d
      FROM v
    UNION ALL
    -- from a period's last play to its end
    SELECT v.seq, v.id, v.per, v.t_end, 'clock', 'clock to period end', v.v_end - v.v_after FROM v WHERE v.k_last = 1
    UNION ALL
    -- a period start: from the previous period's end (or tip-off's even 50%) to nobody's ball
    SELECT v.seq, v.id, v.per, v.t_start, 'period_start', 'ball reset',
           v.v_start_nobody - coalesce((SELECT p.v_end FROM v p WHERE p.per = v.per - 1 AND p.k_last = 1), 0.5)
      FROM v WHERE v.k = 1
    UNION ALL
    -- the ball given to the period's first possession
    SELECT v.seq, v.id, v.per, v.t_start, 'period_start', 'ball to first possession',
           v.v_start_ball - v.v_start_nobody
      FROM v WHERE v.k = 1
  ),
  swing AS (
    SELECT v.*, v.v_after - v.v_before AS d FROM v WHERE abs(v.v_after - v.v_before) >= 1e-12
  ),
  -- The other side of a partnerless play, in five shares to that team's
  -- credited lineup on the play (the five-way split; swap this CTE to change it).
  shares AS (
    SELECT s.seq, f.player, count(*) OVER (PARTITION BY s.seq) AS n
      FROM swing s
      JOIN game g ON TRUE
      JOIN floor5 f ON f.id = s.id AND f.tid = CASE WHEN s.actor_side = 1 THEN g.away_id ELSE g.home_id END
     WHERE s.partner IS NULL
  ),
  credits AS (
    SELECT u.seq, u.id, u.per, u.t, s.side, NULL::int AS player, u.line, u.kind, s.side * u.d AS wpa
      FROM unowned u CROSS JOIN (VALUES (1), (-1)) s(side)
     WHERE abs(u.d) >= 1e-12
    UNION ALL
    -- the play's own side (an assisted made shot: the scorer's part)
    SELECT s.seq, s.id, s.per, s.t, s.actor_side, s.player,
           CASE WHEN s.player IS NULL THEN 'team' ELSE 'player' END, s.kind, s.actor_side * s.d * (1 - s.assist_share)
      FROM swing s
    UNION ALL
    -- the passer of an assisted made shot
    SELECT s.seq, s.id, s.per, s.t, s.actor_side, s.assister, 'player', 'assist', s.actor_side * s.d * s.assist_share
      FROM swing s WHERE s.assister IS NOT NULL
    UNION ALL
    -- the partner
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, s.partner, 'player', s.partner_kind, -s.actor_side * s.d
      FROM swing s WHERE s.partner IS NOT NULL
    UNION ALL
    -- five shares
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, sh.player, 'player', 'opponent ' || s.kind, -s.actor_side * s.d / 5
      FROM swing s JOIN shares sh ON sh.seq = s.seq AND sh.n = 5
    UNION ALL
    -- no partner and no lineup of five: the team line
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, NULL, 'team', 'opponent ' || s.kind, -s.actor_side * s.d
      FROM swing s
     WHERE s.partner IS NULL AND NOT EXISTS (SELECT 1 FROM shares sh WHERE sh.seq = s.seq AND sh.n = 5)
  )
  SELECT c.seq, c.id, c.per, c.t::numeric,
         CASE WHEN c.side = 1 THEN g.home_id ELSE g.away_id END,
         c.player, c.line, c.kind, c.wpa
    FROM credits c CROSS JOIN game g
   ORDER BY c.seq, c.line, c.player
$function$;

REVOKE ALL ON FUNCTION basketball_test.win_prob_states(text, integer[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION basketball_test.win_prob_value(basketball_test.win_prob_model, double precision, integer, boolean, double precision, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION basketball_test.wpa_state_value(basketball_test.win_prob_model, double precision, integer, double precision, boolean, double precision, double precision) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION basketball_test.win_prob_states(text, integer[]) TO app_readonly;
GRANT EXECUTE ON FUNCTION basketball_test.win_prob_value(basketball_test.win_prob_model, double precision, integer, boolean, double precision, double precision) TO app_readonly;
GRANT EXECUTE ON FUNCTION basketball_test.wpa_state_value(basketball_test.win_prob_model, double precision, integer, double precision, boolean, double precision, double precision) TO app_readonly;
