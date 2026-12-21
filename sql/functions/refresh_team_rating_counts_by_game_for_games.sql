-- refresh_team_rating_counts_by_game_for_games(p_game_ids): rebuild basketball_test.team_rating_counts_by_game
-- for these games. NULL = everything; an empty array = nothing.
--
-- Called by etl/etl_full.R Phase 4, before the presets cache that reads it.
CREATE OR REPLACE FUNCTION basketball_test.refresh_team_rating_counts_by_game_for_games(p_game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
SET plan_cache_mode = force_custom_plan
SET work_mem = '256MB'
AS $function$
DECLARE
  v_rows bigint;
BEGIN
  IF p_game_ids IS NOT NULL AND cardinality(p_game_ids) = 0 THEN
    RETURN 0;
  END IF;

  DELETE FROM basketball_test.team_rating_counts_by_game
  WHERE p_game_ids IS NULL OR game_id = ANY (p_game_ids);

  INSERT INTO basketball_test.team_rating_counts_by_game
  SELECT * FROM basketball_test.compute_team_rating_counts_by_game(p_game_ids);

  GET DIAGNOSTICS v_rows = ROW_COUNT;
  RETURN v_rows;
END;
$function$;
