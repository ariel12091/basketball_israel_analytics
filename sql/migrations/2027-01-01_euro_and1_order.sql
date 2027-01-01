-- EuroLeague / EuroCup: and-ones and foul pairs in Player WPA and True PIR
-- (2027-01-01).
--
-- 1. The feed does not link an and-one's foul to its made shot, so the walk
--    priced the foul after the free throw, and the foul handed the ball back to
--    the shooting team: the player fouled got 2 x ball_value too much, the
--    fouler as much too little, and the other team's next play started from the
--    wrong ball. player_wpa_plays (here) and player_rating_plays
--    (sql/functions/player_rating_plays.sql, same change) now walk the foul with
--    its shot, as the Israeli feed's parent link already does. No Israeli number
--    changes.
-- 2. An unsportsmanlike foul on a made basket keeps the ball with the shooting
--    team (the free throw hangs off the basket, so the foul was not seen).
-- 3. A foul drawn goes with the foul at its own clock. By distance alone, two
--    fouls a few seconds apart sent the second player fouled to the first foul.
--
-- Apply with scripts/apply_euro_and1_order.R, which re-rates the EuroLeague
-- games after it. CREATE OR REPLACE keeps the owners and the grants.

CREATE OR REPLACE VIEW euroleague.wpa_actions_v AS
WITH base AS NOT MATERIALIZED (
  SELECT DISTINCT ON (a.game_id, a.source_event_order)
         a.game_id, a.source_event_order::bigint AS o, a.team_id, a.action_player_id, a.play_type,
         a.parent_play_type, a.period, a.event_elapsed_seconds AS el
    FROM euroleague.action_team_context_actions a
   WHERE a.type_lineup = 'offense' OR a.type_lineup IS NULL
   ORDER BY a.game_id, a.source_event_order, (a.type_lineup = 'offense') DESC NULLS LAST, a.team_id
),
-- One pass over the game: for each row, the nearest earlier (p_) and later
-- (n_) row of each type a partner or a free throw can hang off.
near AS NOT MATERIALIZED (
  SELECT b.*,
         max(b.o) FILTER (WHERE b.play_type = 'TO') OVER team_pre AS p_to,
         min(b.o) FILTER (WHERE b.play_type = 'TO') OVER team_post AS n_to,
         max(b.o) FILTER (WHERE b.play_type IN ('2FGA', '3FGA')) OVER team_pre AS p_miss,
         min(b.o) FILTER (WHERE b.play_type IN ('2FGA', '3FGA')) OVER team_post AS n_miss,
         max(b.o) FILTER (WHERE b.play_type = '2FGM') OVER pre AS p_2fgm,
         max(b.o) FILTER (WHERE b.play_type = '3FGM') OVER pre AS p_3fgm,
         max(b.o) FILTER (WHERE b.play_type = 'CM') OVER pre AS p_cm,
         max(b.o) FILTER (WHERE b.play_type = 'OF') OVER pre AS p_of,
         max(b.o) FILTER (WHERE b.play_type = 'CMT') OVER pre AS p_cmt,
         max(b.o) FILTER (WHERE b.play_type = 'CMU') OVER pre AS p_cmu,
         max(b.o) FILTER (WHERE b.play_type = 'CMT1') OVER pre AS p_cmt1,
         max(b.o) FILTER (WHERE b.play_type = 'CMT2') OVER pre AS p_cmt2,
         max(b.o) FILTER (WHERE b.play_type = 'CMTI') OVER pre AS p_cmti,
         max(b.o) FILTER (WHERE b.play_type = 'CMU_DI') OVER pre AS p_cmu_di,
         max(b.o) FILTER (WHERE b.play_type = 'CMU_FL') OVER pre AS p_cmu_fl,
         max(b.o) FILTER (WHERE b.play_type = 'CMD') OVER pre AS p_cmd,
         max(b.o) FILTER (WHERE b.play_type = 'B') OVER pre AS p_b,
         max(b.o) FILTER (WHERE b.play_type = 'C') OVER pre AS p_c,
         min(b.o) FILTER (WHERE b.play_type = 'CM') OVER post AS n_cm,
         min(b.o) FILTER (WHERE b.play_type = 'OF') OVER post AS n_of,
         max(b.o) FILTER (WHERE b.play_type IN ('CM', 'OF', 'CMT', 'CMT1', 'CMT2', 'CMTI', 'CMU', 'CMU_DI', 'CMU_FL', 'CMD')) OVER pre AS p_foul,
         min(b.o) FILTER (WHERE b.play_type IN ('CM', 'OF', 'CMT', 'CMT1', 'CMT2', 'CMTI', 'CMU', 'CMU_DI', 'CMU_FL', 'CMD')) OVER post AS n_foul,
         -- the clock of those two fouls
         (max(ARRAY[b.o, b.el]) FILTER (WHERE b.play_type IN ('CM', 'OF', 'CMT', 'CMT1', 'CMT2', 'CMTI', 'CMU', 'CMU_DI', 'CMU_FL', 'CMD')) OVER pre)[2] AS p_foul_el,
         (min(ARRAY[b.o, b.el]) FILTER (WHERE b.play_type IN ('CM', 'OF', 'CMT', 'CMT1', 'CMT2', 'CMTI', 'CMU', 'CMU_DI', 'CMU_FL', 'CMD')) OVER post)[2] AS n_foul_el,
         lag(b.o) OVER (PARTITION BY b.game_id ORDER BY b.o) AS prev_o,
         lag(b.play_type) OVER (PARTITION BY b.game_id ORDER BY b.o) AS prev_type
    FROM base b
  WINDOW pre AS (PARTITION BY b.game_id ORDER BY b.o ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
         post AS (PARTITION BY b.game_id ORDER BY b.o ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING),
         -- the rows of one team's offence in one period
         team_pre AS (PARTITION BY b.game_id, b.team_id, b.period ORDER BY b.o ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
         team_post AS (PARTITION BY b.game_id, b.team_id, b.period ORDER BY b.o ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)
), linked AS NOT MATERIALIZED (
  SELECT n.game_id, n.o, n.team_id, n.action_player_id, n.play_type, n.period, n.el,
         CASE
           WHEN n.play_type IN ('ST', 'FV') THEN (
             SELECT x.o FROM (VALUES (CASE n.play_type WHEN 'ST' THEN n.p_to ELSE n.p_miss END),
                                     (CASE n.play_type WHEN 'ST' THEN n.n_to ELSE n.n_miss END)) x(o)
              WHERE x.o IS NOT NULL AND abs(x.o - n.o) <= 3
              ORDER BY abs(x.o - n.o), x.o LIMIT 1)
           WHEN n.play_type = 'AS' AND n.prev_type IN ('2FGM', '3FGM') THEN n.prev_o
           WHEN n.play_type IN ('FTA', 'FTM') THEN
             CASE n.parent_play_type
               WHEN '2FGM' THEN n.p_2fgm WHEN '3FGM' THEN n.p_3fgm WHEN 'CM' THEN n.p_cm WHEN 'OF' THEN n.p_of
               WHEN 'CMT' THEN n.p_cmt WHEN 'CMU' THEN n.p_cmu
               WHEN 'CMT1' THEN n.p_cmt1 WHEN 'CMT2' THEN n.p_cmt2 WHEN 'CMTI' THEN n.p_cmti
               WHEN 'CMU_DI' THEN n.p_cmu_di WHEN 'CMU_FL' THEN n.p_cmu_fl WHEN 'CMD' THEN n.p_cmd
               WHEN 'B' THEN n.p_b WHEN 'C' THEN n.p_c END
           -- A foul drawn is logged next to its foul, before or after it: the
           -- foul at its own clock, else the nearer, at most 3 events away (its
           -- parent type can name the made shot of an and-one instead of the
           -- foul). Without the clock, two fouls a few seconds apart sent the
           -- second player fouled to the first foul (2027-01-01).
           WHEN n.play_type = 'RV' THEN (
             SELECT x.o FROM (VALUES (n.p_foul, n.p_foul_el), (n.n_foul, n.n_foul_el)) x(o, el)
              WHERE x.o IS NOT NULL AND abs(x.o - n.o) <= 3
              ORDER BY (x.el = n.el) DESC, abs(x.o - n.o), x.o LIMIT 1)
         END AS pid
    FROM near n
)
SELECT l.game_id, l.o AS id, l.pid, l.period AS per,
       (CASE WHEN l.period <= 4 THEN 2400 - l.el ELSE 2400 + 300 * (l.period - 4) - l.el END)::double precision AS t,
       CASE WHEN l.play_type IN ('2FGA', '2FGM', '3FGA', '3FGM') THEN 'shot'
            WHEN l.play_type IN ('FTA', 'FTM') THEN 'freeThrow'
            WHEN l.play_type IN ('D', 'O') THEN 'rebound'
            WHEN l.play_type = 'TO' THEN 'turnover'
            WHEN l.play_type = 'ST' THEN 'steal'
            WHEN l.play_type = 'FV' THEN 'block'
            WHEN l.play_type = 'RV' THEN 'foul-drawn'
            WHEN l.play_type = 'AS' THEN 'assist'
            WHEN l.play_type IN ('CM', 'OF', 'CMT', 'CMT1', 'CMT2', 'CMTI', 'CMU', 'CMU_DI', 'CMU_FL', 'CMD', 'B', 'C') THEN 'foul'
            ELSE l.play_type END AS type,
       CASE WHEN l.play_type = 'D' THEN 'defensive' WHEN l.play_type = 'O' THEN 'offensive'
            WHEN l.play_type = 'CM' THEN 'personal' WHEN l.play_type = 'OF' THEN 'offensive'
            WHEN l.play_type IN ('CMT', 'CMT1', 'CMT2', 'CMTI', 'B', 'C') THEN 'technical'
            WHEN l.play_type IN ('CMU', 'CMU_DI', 'CMU_FL') THEN 'unsportsmanlike'
            WHEN l.play_type = 'CMD' THEN 'disqualifying' END AS ptype,
       CASE WHEN l.play_type IN ('2FGM', '3FGM', 'FTM') THEN 'made'
            WHEN l.play_type IN ('2FGA', '3FGA') AND blk.pid IS NOT NULL THEN 'blocked'
            WHEN l.play_type IN ('2FGA', '3FGA', 'FTA') THEN 'missed' END AS made,
       CASE WHEN l.play_type LIKE '2FG_' THEN 2 WHEN l.play_type LIKE '3FG_' THEN 3 END AS points,
       l.action_player_id::integer AS player, l.team_id AS off_id
  FROM linked l
  LEFT JOIN (SELECT DISTINCT f.game_id, f.pid FROM linked f WHERE f.play_type = 'FV') blk
    ON blk.game_id = l.game_id AND blk.pid = l.o;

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
  -- The foul of each and-one, by the made shot its free throw hangs off: the
  -- foul whose parent is the shot, else the first foul at the shot's clock by
  -- the other team (EuroLeague does not link the foul to the shot). TWIN: the
  -- same rule as player_rating_trips' and1_foul.
  and1_foul AS (
    SELECT DISTINCT ON (s.id) s.id AS shot_id, f.id AS foul_id
      FROM act s
      JOIN act f ON f.type = 'foul'
      LEFT JOIN roster rf ON rf.player = f.player
     WHERE s.type = 'shot' AND s.made = 'made'
       AND EXISTS (SELECT 1 FROM act x WHERE x.pid = s.id AND x.type = 'freeThrow')
       AND (f.pid = s.id OR (f.t = s.t AND rf.tid IS DISTINCT FROM s.off_id AND f.id > s.id))
     ORDER BY s.id, (f.pid = s.id) DESC NULLS LAST, f.id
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
