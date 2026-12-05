-- Win probability, v3 (2026-12-05): docs/shared_definitions.md, "Win
-- probability". Follows 2026-11-24_win_probability_v2.sql.
-- Applied by scripts/apply_win_probability.R (dry run by default), then
-- scripts/fit_win_probability.R --write stores the v3 fit.
--
-- The user: every game starts at 50/50 and moves with the game only (the
-- pre-game ratings and home edge gave openings that looked arbitrary). The fit
-- stores h, h euro and k as 0; this change takes the ball term off the game's
-- opening possession, so tip-off reads exactly 50%. Same signature and output
-- columns, so CREATE OR REPLACE keeps app_readonly's EXECUTE: no security
-- re-apply. win_prob_states() is unchanged.

-- P(home wins) = Phi((margin + b * ball + mu * t / 2400) / (sigma * sqrt((t + c) / 2400))),
-- mu = home advantage (0 at a neutral venue; its own value for 'euro' when
-- home_advantage_euro is set) + k * rating difference, the rating term only
-- once both teams have played rating_min_games regular-season games,
-- rating = 100 * prior net / (prior possessions + K). The game's opening
-- possession carries no ball term (v3): tip-off is even. The final row is 1 or 0
-- from the result. No rows when no fit is active.
CREATE OR REPLACE FUNCTION basketball_test.game_win_probability(p_league text, p_game_id integer)
RETURNS TABLE (
  possession_no integer,
  is_final boolean,
  period integer,
  seconds_left numeric,
  home_team_id integer,
  away_team_id integer,
  home_has_ball boolean,
  home_score numeric,
  away_score numeric,
  home_win_probability double precision,
  fit_id integer
)
LANGUAGE sql
STABLE
SET plan_cache_mode = force_custom_plan
AS $function$
  SELECT s.possession_no, s.is_final, s.period, s.seconds_left, s.home_team_id, s.away_team_id,
         s.home_has_ball, s.home_score, s.away_score,
         CASE WHEN s.is_final THEN CASE WHEN s.home_won THEN 1.0 ELSE 0.0 END
              ELSE 0.5 * erfc(-z.z / sqrt(2.0)) END,
         m.fit_id
    FROM basketball_test.win_prob_states(p_league, ARRAY[p_game_id]) s
   CROSS JOIN (SELECT * FROM basketball_test.win_prob_model WHERE active) m
   CROSS JOIN LATERAL (
     SELECT ((s.home_score - s.away_score)::double precision
             + m.ball_value * CASE WHEN s.possession_no = 1 THEN 0 WHEN s.home_has_ball THEN 1 ELSE -1 END
             + (CASE WHEN s.neutral THEN 0
                     WHEN p_league = 'euro' THEN COALESCE(m.home_advantage_euro, m.home_advantage)
                     ELSE m.home_advantage END
                + CASE WHEN least(s.home_prior_games, s.away_prior_games) >= m.rating_min_games THEN 1 ELSE 0 END
                * m.rating_weight * 100 * (s.home_prior_net::double precision / (s.home_prior_poss::double precision + m.rating_shrink_poss)
                                         - s.away_prior_net::double precision / (s.away_prior_poss::double precision + m.rating_shrink_poss)))
               * s.seconds_left::double precision / 2400)
            / (m.sigma * sqrt((s.seconds_left::double precision + m.c_seconds) / 2400)) AS z
   ) z
   ORDER BY s.possession_no
$function$;
