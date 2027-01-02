CREATE OR REPLACE FUNCTION basketball_test.refresh_player_stats_actions_for_games(
  p_game_ids int4[]
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
  inserted_count bigint;
BEGIN
  IF p_game_ids IS NULL OR array_length(p_game_ids, 1) IS NULL THEN
    DELETE FROM basketball_test.player_stats_actions_by_game;
  ELSE
    DELETE FROM basketball_test.player_stats_actions_by_game
    WHERE game_id = ANY(p_game_ids);
  END IF;

  INSERT INTO basketball_test.player_stats_actions_by_game
  SELECT *
  FROM basketball_test.compute_player_stats_actions_by_game(p_game_ids);

  GET DIAGNOSTICS inserted_count = ROW_COUNT;

  -- The per-game counts read these rows, and the season table refreshed next
  -- reads the counts.
  PERFORM basketball_test.refresh_player_game_counts_for_games(p_game_ids);

  RETURN inserted_count;
END;
$$;
