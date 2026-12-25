-- player_rating_finish(...): the one owner of the player rating's formula
-- (docs/superpowers/specs/2026-12-25-player-rating-design.md). Both leagues'
-- Player Stats readers sum the per-game counts and call it with the
-- league-season constants of player_rating_constants().
--
--   value     = val_raw     - k_val x poss + 0.18 x (used - u x poss)
--   lev_value = lev_raw / n - k_lev x poss + 0.18 x (used - u x poss)
--
-- 0.18 points per used possession above the league share: 0.75 points a game
-- for a team's top-usage regular (the star-off-the-floor test, 2026-12-24). The
-- usage credit is two-way and sums to zero over the league. A NULL constant
-- (no possessions or no plays in the league-season window) gives NULL.

DROP FUNCTION IF EXISTS basketball_test.player_rating_finish(double precision, double precision, integer, integer,
  double precision, double precision, double precision, double precision);

CREATE FUNCTION basketball_test.player_rating_finish(
  p_val_raw double precision,
  p_lev_raw double precision,
  p_used integer,
  p_poss integer,
  p_k_val double precision,
  p_k_lev double precision,
  p_n double precision,
  p_u double precision,
  OUT value double precision,
  OUT lev_value double precision
)
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT p_val_raw - p_k_val * p_poss + 0.18 * (p_used - p_u * p_poss),
         p_lev_raw / NULLIF(p_n, 0) - p_k_lev * p_poss + 0.18 * (p_used - p_u * p_poss)
$$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_finish(double precision, double precision, integer, integer,
  double precision, double precision, double precision, double precision) FROM PUBLIC;
