-- The player rating's free-throw and bonus constants, one row per league
-- (docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md).
-- Written by scripts/fit_rating_play_constants.R --write; read by
-- basketball_test.player_rating_plays(), which raises an error when its
-- league has no row. Applied by scripts/apply_rating_trips.R.
CREATE TABLE IF NOT EXISTS basketball_test.player_rating_play_constants (
  league      text PRIMARY KEY CHECK (league IN ('il', 'euro')),
  p_first     double precision NOT NULL,  -- make rate, non-last free throw of a personal trip
  p_last      double precision NOT NULL,  -- make rate, last free throw of a personal trip
  p_and1      double precision NOT NULL,  -- make rate, an and-one's free throw
  p_special   double precision NOT NULL,  -- make rate, unsportsmanlike / disqualifying trips
  p_tech      double precision NOT NULL,  -- make rate, technical free throws
  c_bonus     double precision NOT NULL,  -- credit for a foul drawn before the bonus
  foul_rate   double precision NOT NULL,  -- team fouls a minute (Q1-Q4)
  bonus_extra double precision NOT NULL,  -- m: extra value a foul in the bonus brings
  scale       double precision NOT NULL,  -- model to observed bonus value
  n_trips     bigint,
  n_fouls     bigint,
  seasons     text,
  fitted_at   timestamptz NOT NULL DEFAULT now()
);

REVOKE ALL ON TABLE basketball_test.player_rating_play_constants FROM PUBLIC;
GRANT SELECT ON TABLE basketball_test.player_rating_play_constants TO service_role;

-- As sql/security/enable_readonly_rls.sql does for every base table (the
-- nightly security audit fails on a table without it); the owner and
-- service_role, the only callers of player_rating_plays(), bypass it.
ALTER TABLE basketball_test.player_rating_play_constants ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS app_readonly_select_all ON basketball_test.player_rating_play_constants;
CREATE POLICY app_readonly_select_all ON basketball_test.player_rating_play_constants
  FOR SELECT TO app_readonly USING (true);
