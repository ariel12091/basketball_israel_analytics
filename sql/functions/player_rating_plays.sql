-- player_rating_plays(league, game): each credited play's points value and
-- leverage, for the player rating (docs/superpowers/specs/2026-12-25-player-rating-design.md).
-- Built from player_wpa_plays (sql/migrations/2026-12-24_win_prob_steal.sql) by exact
-- edits (scratch generator): the same walk and credit rules, the players' own
-- rows only (no clock, team line or five-way share). val = the credited change in
-- margin + ball_value x ball (+ steal_value x ball after a steal); lev = the slope
-- of win probability before the play; wpa = player_wpa_plays' value of the row
-- (0 where only the points value moved).
-- Free-throw trips and the bonus step (docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md):
-- val alone gains a per-play adjustment, from player_rating_trips() and the
-- league's player_rating_play_constants row (an error when it is missing): the
-- awarding foul +R (the trip's expected value; and-one +2b more), each free
-- throw minus its expected value, an and-one's basket -2b (a plain make), and
-- a counted foul before the bonus c_bonus toward the team that drew it. A trip
-- sums to its free throws' face values; d, wpa and lev are unchanged.
-- source_action_id = the credited player's own action row: the play for its
-- actor, the steal, block, foul drawn or assist for a partner or passer (the
-- row that made them one). player_rating_credits() files the credit there, so
-- nobody searches the plays for it again.
DROP FUNCTION IF EXISTS basketball_test.player_rating_plays(text, integer);

CREATE FUNCTION basketball_test.player_rating_plays(p_league text, p_game_id integer)
 RETURNS TABLE(seq integer, action_id bigint, team_id integer, player_id integer, kind text, val double precision, lev double precision, wpa double precision,
               source_action_id bigint)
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
  -- The partner of a play: the first steal of a turnover, block of a shot,
  -- player fouled of a foul.
  partner AS (
    SELECT DISTINCT ON (a.pid, a.type) a.pid, a.type, a.player, r.tid, a.id
      FROM act a
      JOIN roster r ON r.player = a.player
     WHERE a.type IN ('steal', 'block', 'foul-drawn') AND a.player IS NOT NULL
     ORDER BY a.pid, a.type, a.id
  ),
  -- The passer of a made shot: the first assist on it, by a teammate other
  -- than the scorer (checked in eff).
  assister AS (
    SELECT DISTINCT ON (a.pid) a.pid, a.player, a.id
      FROM act a
     WHERE a.type = 'assist' AND a.player IS NOT NULL AND a.pid IS NOT NULL
     ORDER BY a.pid, a.id
  ),
  ft_last AS (
    SELECT a.pid, max(a.id) AS last_id FROM act a WHERE a.type = 'freeThrow' GROUP BY a.pid
  ),
  -- The game's free-throw trips and team fouls (player_rating_trips: the one
  -- owner of how a trip is recognised).
  tr AS (
    SELECT * FROM basketball_test.player_rating_trips(p_league, p_game_id)
  ),
  -- The foul of each and-one, by the made shot its free throw hangs off. TWIN:
  -- player_wpa_plays works it out itself (test-player-rating-db.R pins the two
  -- walks to each other).
  and1_foul AS (
    SELECT tr.trip_id AS shot_id, tr.action_id AS foul_id
      FROM tr WHERE tr.kind = 'foul' AND tr.trip_id <> tr.action_id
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
             WHERE a.type = 'foul' AND a.ptype ~* 'unsportsmanlike|disqualif'
            UNION ALL
            SELECT af.shot_id, FALSE
              FROM and1_foul af JOIN act a ON a.id = af.foul_id
             WHERE a.ptype ~* 'unsportsmanlike|disqualif') x
     GROUP BY x.ft_pid
  ),
  -- The plays, in the order the spike walks them: by parent (or own id), then id.
  -- An and-one's foul goes with its shot, before the free throw: the EuroLeague
  -- feed does not link it, and walked on its own it came after the free throw
  -- and handed the ball back to the shooting team (2027-01-01).
  plays AS (
    SELECT row_number() OVER (ORDER BY coalesce(af.shot_id, a.pid, a.id), a.id)::int AS seq, a.*,
           coalesce(af.shot_id, a.pid, a.id) AS pkey
      FROM act a
      LEFT JOIN and1_foul af ON af.foul_id = a.id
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
           -- an and-one's foul: the Israeli feed hangs the player fouled off the
           -- shot, not the foul (credit only: the ball above reads pd alone)
           CASE p.type WHEN 'turnover' THEN ps.player WHEN 'shot' THEN pb.player
                       WHEN 'foul' THEN coalesce(pd.player, pd1.player) END AS partner,
           -- the partner's own row
           CASE p.type WHEN 'turnover' THEN ps.id WHEN 'shot' THEN pb.id
                       WHEN 'foul' THEN coalesce(pd.id, pd1.id) END AS partner_row,
           -- a turnover with a steal: the ball after it is worth the steal value
           -- more to the team that stole it, until the next play
           (p.type = 'turnover' AND ps.player IS NOT NULL) AS stolen,
           -- The passer's share of an assisted made shot; the scorer keeps the rest.
           CASE WHEN rp.tid = ra.tid AND pa.player <> p.player THEN pa.player END AS assister,
           pa.id AS assister_row,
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
      LEFT JOIN tr ta ON ta.action_id = p.id AND ta.kind = 'foul' AND p.type = 'foul'
                     AND ta.trip_id IS NOT NULL AND ta.trip_id <> p.id
      LEFT JOIN partner pd1 ON pd1.pid = ta.trip_id AND pd1.type = 'foul-drawn'
                           AND pd1.tid IS DISTINCT FROM ra.tid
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
           CASE WHEN s.k_last = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.stolen, s.t_end, g.mu) END AS v_end,
           -- the play's points value: margin + ball value x ball (+ the steal value after a steal)
           CASE WHEN s.t <= 0 THEN s.margin_before
                ELSE s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END
                     + CASE WHEN s.loose_before IS NULL AND s.stolen_before THEN (md.m).steal_value * s.ball_before ELSE 0 END END AS p_before,
           CASE WHEN s.t <= 0 THEN s.margin_after
                ELSE s.margin_after + (md.m).ball_value * s.ball_after * CASE WHEN s.loose_after IS NULL THEN 1 ELSE 2 * s.loose_after - 1 END
                     + CASE WHEN s.loose_after IS NULL AND s.stolen THEN (md.m).steal_value * s.ball_after ELSE 0 END END AS p_after,
           -- leverage: the slope of the win-probability curve at the state before the play
           exp(-0.5 * power((CASE WHEN s.t <= 0 THEN s.margin_before
                ELSE s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END
                     + CASE WHEN s.loose_before IS NULL AND s.stolen_before THEN (md.m).steal_value * s.ball_before ELSE 0 END END + g.mu * greatest(s.t, 0) / 2400)
                            / ((md.m).sigma * sqrt((greatest(s.t, 0) + (md.m).c_seconds) / 2400)), 2))
             / sqrt(2 * pi()) / ((md.m).sigma * sqrt((greatest(s.t, 0) + (md.m).c_seconds) / 2400)) AS lev
      FROM st s CROSS JOIN model md CROSS JOIN game g
  ),
  cst AS (
    SELECT (basketball_test.player_rating_play_constants_for(p_league)).*
  ),
  bv AS (
    SELECT (md.m).ball_value AS b FROM model md
  ),
  -- fouls with a rostered player fouled (an and-one's hangs off the shot):
  -- only these carry a trip's value or the bonus step, since the walk credits
  -- no one for the others
  drawn AS (
    SELECT f.action_id
      FROM tr f
     WHERE f.kind = 'foul'
       AND EXISTS (SELECT 1 FROM partner pp
                    WHERE pp.type = 'foul-drawn' AND pp.pid IN (f.action_id, f.trip_id)
                      AND pp.tid IS DISTINCT FROM f.foul_team_id)
  ),
  -- trips with exactly one awarding foul, drawn, and every free throw by a
  -- rostered player; any other trip is valued as before
  trip_ok AS (
    SELECT f.trip_id, min(f.action_id) AS foul_id
      FROM tr f WHERE f.kind = 'foul' AND f.trip_id IS NOT NULL
     GROUP BY f.trip_id
    HAVING count(*) = 1 AND bool_and(f.action_id IN (SELECT d.action_id FROM drawn d))
       AND NOT EXISTS (SELECT 1 FROM tr x JOIN act a ON a.id = x.action_id
                        WHERE x.kind = 'freeThrow' AND x.trip_id = f.trip_id
                          AND NOT EXISTS (SELECT 1 FROM roster r WHERE r.player = a.player))
  ),
  -- each free throw's expected value: its make rate times its value made plus
  -- the rest times its value missed, the values the walk gives it (a last free
  -- throw swings the ball while the clock runs)
  ft_e AS (
    SELECT x.action_id, x.trip_id, CASE WHEN a.off_id = g.home_id THEN 1 ELSE -1 END AS side,
           CASE WHEN x.ft_class = 'first' THEN c.p_first
                WHEN x.ft_class = 'special' THEN c.p_special
                WHEN x.ft_class = 'tech' THEN c.p_tech
                WHEN x.t <= 0 THEN pl.p
                ELSE pl.p * (1 - 2 * bv.b) + (1 - pl.p) * (bv.b * (2 * 156.0 / 1172 - 1) - bv.b) END AS e
      FROM tr x
      JOIN trip_ok k ON k.trip_id = x.trip_id
      JOIN act a ON a.id = x.action_id
     CROSS JOIN cst c CROSS JOIN bv CROSS JOIN game g
     CROSS JOIN LATERAL (SELECT CASE x.ft_class WHEN 'and1' THEN c.p_and1 ELSE c.p_last END AS p) pl
     WHERE x.kind = 'freeThrow'
  ),
  -- the adjustment to each play's points value, home's side
  adj AS (
    SELECT u.id, sum(u.a) AS a
      FROM (
        -- each free throw: minus what it was expected to be worth
        SELECT e.action_id AS id, -e.side * e.e AS a FROM ft_e e
        UNION ALL
        -- the awarding foul: the trip's expected value (an and-one: 2b more)
        SELECT t.foul_id, t.side * (t.r + CASE WHEN s.id IS NOT NULL AND s.t > 0 THEN 2 * bv.b ELSE 0 END)
          FROM (SELECT k.trip_id, k.foul_id, max(e.side) AS side, sum(e.e) AS r
                  FROM trip_ok k JOIN ft_e e ON e.trip_id = k.trip_id GROUP BY k.trip_id, k.foul_id) t
          LEFT JOIN act s ON s.id = t.trip_id AND s.type = 'shot'
         CROSS JOIN bv
        UNION ALL
        -- an and-one's basket: a plain made basket (the ball to the defence)
        SELECT s.id, -(CASE WHEN s.off_id = g.home_id THEN 1 ELSE -1 END) * 2 * bv.b
          FROM trip_ok k JOIN act s ON s.id = k.trip_id AND s.type = 'shot' AND s.t > 0
         CROSS JOIN bv CROSS JOIN game g
         WHERE EXISTS (SELECT 1 FROM ft_e e WHERE e.trip_id = k.trip_id)
        UNION ALL
        -- the bonus step: toward the team that drew a foul committed before the bonus
        SELECT f.action_id, -(CASE WHEN f.foul_team_id = g.home_id THEN 1 ELSE -1 END) * c.c_bonus
          FROM tr f CROSS JOIN cst c CROSS JOIN game g
         WHERE f.kind = 'foul' AND f.counts_as_team_foul AND f.team_fouls_before < 4
           AND f.action_id IN (SELECT d.action_id FROM drawn d)
      ) u
     GROUP BY u.id
  ),
  swing AS (
    SELECT v.*, v.v_after - v.v_before AS d, v.p_after - v.p_before + coalesce(j.a, 0) AS dp
      FROM v LEFT JOIN adj j ON j.id = v.id
     WHERE abs(v.v_after - v.v_before) >= 1e-12 OR abs(v.p_after - v.p_before + coalesce(j.a, 0)) >= 1e-12
  ),
  credits AS (
    -- the play's own side (an assisted made shot: the scorer's part)
    SELECT s.seq, s.id, s.actor_side AS side, s.player,
           s.kind, s.actor_side * s.d * (1 - s.assist_share) AS wpa, s.actor_side * s.dp * (1 - s.assist_share) AS val, s.lev,
           s.id AS source_id
      FROM swing s WHERE s.player IS NOT NULL
    UNION ALL
    -- the passer of an assisted made shot
    SELECT s.seq, s.id, s.actor_side, s.assister, 'assist', s.actor_side * s.d * s.assist_share, s.actor_side * s.dp * s.assist_share, s.lev,
           s.assister_row
      FROM swing s WHERE s.assister IS NOT NULL
    UNION ALL
    -- the partner
    SELECT s.seq, s.id, -s.actor_side, s.partner, s.partner_kind, -s.actor_side * s.d, -s.actor_side * s.dp, s.lev,
           s.partner_row
      FROM swing s WHERE s.partner IS NOT NULL
  )
  SELECT c.seq, c.id, CASE WHEN c.side = 1 THEN g.home_id ELSE g.away_id END,
         c.player, c.kind, c.val, c.lev, c.wpa, c.source_id
    FROM credits c CROSS JOIN game g
   ORDER BY c.seq, c.player
$function$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_plays(text, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION basketball_test.player_rating_plays(text, integer) TO service_role;
