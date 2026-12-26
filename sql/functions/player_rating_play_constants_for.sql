-- player_rating_play_constants_for(league): the league's row of
-- player_rating_play_constants, or an error naming the league when there is
-- none, so player_rating_plays() never rates with silent zeros
-- (docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md).
CREATE OR REPLACE FUNCTION basketball_test.player_rating_play_constants_for(p_league text)
 RETURNS basketball_test.player_rating_play_constants
 LANGUAGE plpgsql
 STABLE
AS $function$
DECLARE
  r basketball_test.player_rating_play_constants;
BEGIN
  SELECT c.* INTO r FROM basketball_test.player_rating_play_constants c WHERE c.league = p_league;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'player_rating_plays: no play constants for league %', p_league;
  END IF;
  RETURN r;
END
$function$;

REVOKE ALL ON FUNCTION basketball_test.player_rating_play_constants_for(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION basketball_test.player_rating_play_constants_for(text) TO service_role;
