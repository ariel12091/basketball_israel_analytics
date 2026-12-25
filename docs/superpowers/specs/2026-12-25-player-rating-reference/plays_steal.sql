  WITH model AS (
    SELECT m FROM basketball_test.win_prob_model m WHERE m.active
  ), game AS (
    SELECT s.home_team_id AS home_id, s.away_team_id AS away_id,
           basketball_test.win_prob_mu(md.m, 'il', s.neutral, s.home_prior_net, s.home_prior_poss,
                                       s.away_prior_net, s.away_prior_poss,
                                       s.home_prior_games, s.away_prior_games) AS mu
      FROM basketball_test.win_prob_states('il', ARRAY[$1::int]) s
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
     WHERE 'il' = 'il' AND d.game_id = $1::int
       AND (d.type_lineup = 'offense' OR d.type_lineup IS NULL)
     ORDER BY d.id, (d.type_lineup = 'offense') DESC)
    UNION ALL
    SELECT w.id, w.pid, w.per, w.t, w.type, w.ptype, w.made, w.points, NULLIF(w.player, 0), w.off_id
      FROM euroleague.wpa_actions_v w
     WHERE 'il' = 'euro' AND w.game_id = $1::int
  ),
  -- Each player's team in this game.
  roster AS (
    SELECT DISTINCT l.player_id AS player, l.team_id AS tid
      FROM basketball_test.lineups_lookup l
     WHERE 'il' = 'il' AND l.game_id = $1::int
    UNION
    SELECT r.player_id::integer, r.team_id
      FROM euroleague.full_rosters r
     WHERE 'il' = 'euro' AND r.game_id = $1::int
  ),
  -- Each team's credited lineup on each action (rule 6: events follow credit).
  floor5 AS (
    SELECT DISTINCT d.id::bigint AS id, d.team_id AS tid, l.player_id AS player
      FROM basketball_test.df_pts_poss_lineups_longer_mv d
      JOIN basketball_test.lineups_lookup l
        ON l.game_id = d.game_id AND l.lineup_hash = d.credit_lineup_hash AND l.is_on_verdict = 1
     WHERE 'il' = 'il' AND d.game_id = $1::int
       AND d.type_lineup IN ('offense', 'defense')
    UNION ALL
    SELECT f.id, f.team_id, f.player_id
      FROM euroleague.wpa_floor_v f
     WHERE 'il' = 'euro' AND f.game_id = $1::int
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
           CASE WHEN p.type = 'turnover' AND ps.player IS NOT NULL THEN 0.21::double precision ELSE 0 END AS steal_bonus,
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
           coalesce(lag(e.steal_bonus) OVER (PARTITION BY e.per ORDER BY e.seq), 0) AS bonus_before,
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
           basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.t, g.mu) AS v_before,
           basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t, g.mu) AS v_after,
           CASE WHEN s.k = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, 0, NULL, s.t_start, g.mu) END AS v_start_nobody,
           CASE WHEN s.k = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, s.period_ball, NULL, s.t_start, g.mu) END AS v_start_ball,
           CASE WHEN s.k > 1 THEN basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.t_prev, g.mu) END AS v_before_at_prev,
           CASE WHEN s.k_last = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t_end, g.mu) END AS v_end,
           CASE WHEN s.t <= 0 THEN s.margin_before
                ELSE s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END
                     + CASE WHEN s.loose_before IS NULL THEN s.bonus_before * s.ball_before ELSE 0 END END AS p_before,
           CASE WHEN s.t <= 0 THEN s.margin_after
                ELSE s.margin_after + (md.m).ball_value * s.ball_after * CASE WHEN s.loose_after IS NULL THEN 1 ELSE 2 * s.loose_after - 1 END
                     + CASE WHEN s.loose_after IS NULL THEN s.steal_bonus * s.ball_after ELSE 0 END END AS p_after,
           CASE WHEN s.t <= 0 THEN 0 ELSE
             exp(-0.5 * power((s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END + g.mu * s.t / 2400)
                              / ((md.m).sigma * sqrt((s.t + (md.m).c_seconds) / 2400)), 2))
             / sqrt(2 * pi()) / ((md.m).sigma * sqrt((s.t + (md.m).c_seconds) / 2400)) END AS lev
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
    SELECT v.*, v.v_after - v.v_before AS d, v.p_after - v.p_before AS dp FROM v
     WHERE abs(v.v_after - v.v_before) >= 1e-12 OR abs(v.p_after - v.p_before) >= 1e-12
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
    SELECT u.seq, u.id, u.per, u.t, s.side, NULL::int AS player, u.line, u.kind, s.side * u.d AS wpa, NULL::double precision AS pts, NULL::double precision AS lev
      FROM unowned u CROSS JOIN (VALUES (1), (-1)) s(side)
     WHERE abs(u.d) >= 1e-12
    UNION ALL
    -- the play's own side (an assisted made shot: the scorer's part)
    SELECT s.seq, s.id, s.per, s.t, s.actor_side, s.player,
           CASE WHEN s.player IS NULL THEN 'team' ELSE 'player' END, s.kind, s.actor_side * s.d * (1 - s.assist_share), s.actor_side * s.dp * (1 - s.assist_share), s.lev
      FROM swing s
    UNION ALL
    -- the passer of an assisted made shot
    SELECT s.seq, s.id, s.per, s.t, s.actor_side, s.assister, 'player', 'assist', s.actor_side * s.d * s.assist_share, s.actor_side * s.dp * s.assist_share, s.lev
      FROM swing s WHERE s.assister IS NOT NULL
    UNION ALL
    -- the partner
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, s.partner, 'player', s.partner_kind, -s.actor_side * s.d, -s.actor_side * s.dp, s.lev
      FROM swing s WHERE s.partner IS NOT NULL
    UNION ALL
    -- five shares
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, sh.player, 'player', 'opponent ' || s.kind, -s.actor_side * s.d / 5, -s.actor_side * s.dp / 5, s.lev
      FROM swing s JOIN shares sh ON sh.seq = s.seq AND sh.n = 5
    UNION ALL
    -- no partner and no lineup of five: the team line
    SELECT s.seq, s.id, s.per, s.t, -s.actor_side, NULL, 'team', 'opponent ' || s.kind, -s.actor_side * s.d, -s.actor_side * s.dp, s.lev
      FROM swing s
     WHERE s.partner IS NULL AND NOT EXISTS (SELECT 1 FROM shares sh WHERE sh.seq = s.seq AND sh.n = 5)
  )
  SELECT c.seq, c.id, c.per, c.t::numeric,
         CASE WHEN c.side = 1 THEN g.home_id ELSE g.away_id END,
         c.player, c.line, c.kind, c.wpa, c.pts, c.lev
    FROM credits c CROSS JOIN game g
   ORDER BY c.seq, c.line, c.player
