-- compute_team_rating_counts_by_game(p_game_ids): the rows of
-- basketball_test.team_rating_counts_by_game. NULL = every game.
--
-- One row per game, team, perspective and starters split (credited lineup), with
-- the counts get_team_ratings_dynamic() sums. Predicates are the ones in that
-- function's clutch path; edit both together (test-team-reader-paths-db.R).
-- Rows without a perspective (substitutions, timeouts) are kept on purpose: the
-- reader counts a game as played when any row survives the starters filter.
CREATE OR REPLACE FUNCTION basketball_test.compute_team_rating_counts_by_game(p_game_ids int4[])
RETURNS TABLE (game_id integer, team_id integer, type_lineup text, own_starters integer, opp_starters integer, pts numeric, poss integer, fga integer, layup_att integer, dunk_att integer, fg3_att integer, c3_att integer, c3_known_att integer, fg3_made integer, ftm integer, fta integer)
LANGUAGE sql
STABLE
SET plan_cache_mode = force_custom_plan
AS $function$
  SELECT d.game_id, d.team_id, d.type_lineup, d.credit_own_starters, d.credit_opp_starters,
         SUM(d.team_score),
         (COUNT(*) FILTER (WHERE d.final_end_poss IS TRUE))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot'))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 2 AND d.parameters_type = 'lay-up'))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 2 AND d.parameters_type IN ('dunk', 'allyhoop')))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 3))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 3 AND z.is_corner3 IS TRUE))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 3 AND z.is_corner3 IS NOT NULL))::int,
         (COUNT(*) FILTER (WHERE d.type = 'shot' AND d.parameters_points = 3 AND d.parameters_made = 'made'))::int,
         (COUNT(*) FILTER (WHERE d.type = 'freeThrow' AND d.parameters_made = 'made'))::int,
         (COUNT(*) FILTER (WHERE d.type = 'freeThrow'))::int
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    LEFT JOIN basketball_test.shot_zones z ON z.game_id = d.game_id AND z.id = d.id
   WHERE p_game_ids IS NULL OR d.game_id = ANY (p_game_ids)
   GROUP BY d.game_id, d.team_id, d.type_lineup, d.credit_own_starters, d.credit_opp_starters
$function$;
