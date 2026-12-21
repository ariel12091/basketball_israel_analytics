-- Called by refresh_player_four_factors_by_game_for_games. NULL = every game.
CREATE OR REPLACE FUNCTION basketball_test.refresh_player_onoff_totals_by_game_for_games(game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
AS $function$
DECLARE
  inserted_count bigint := 0;
  every_game boolean := game_ids IS NULL;
BEGIN
  DELETE FROM basketball_test.player_onoff_totals_by_game t
   WHERE every_game OR t.game_id = ANY(game_ids);

  INSERT INTO basketball_test.player_onoff_totals_by_game (
    player_id, team_id, game_id, game_year, is_on_key, type_lineup, total_points,
    total_poss, ts_poss_count, oreb_count, oreb_opportunities, tov_count,
    steal_count, deflection_count, total_ft_attempts, total_fga, total_fgm,
    total_fg3_made, player_ts_poss_count, player_tov_count, minutes, fg2_made,
    fg2_att, fg3_made, fg3_att, layup_made, layup_att, dunk_made, dunk_att,
    c3_made, c3_att, c3_known_att, onoff_minutes
  )
  SELECT
    p.player_id, p.team_id, p.game_id, p.game_year, p.is_on_key, p.type_lineup,
    sum(p.total_points), sum(p.total_poss), sum(p.ts_poss_count),
    sum(p.oreb_count), sum(p.oreb_opportunities), sum(p.tov_count),
    sum(p.steal_count), sum(p.deflection_count), sum(p.total_ft_attempts),
    sum(p.total_fga), sum(p.total_fgm), sum(p.total_fg3_made),
    sum(p.player_ts_poss_count), sum(p.player_tov_count), sum(p.minutes),
    sum(p.fg2_made), sum(p.fg2_att), sum(p.fg3_made), sum(p.fg3_att),
    sum(p.layup_made), sum(p.layup_att), sum(p.dunk_made), sum(p.dunk_att),
    sum(p.c3_made), sum(p.c3_att), sum(p.c3_known_att), sum(p.onoff_minutes)
    FROM basketball_test.player_four_factors_by_game p
   WHERE every_game OR p.game_id = ANY(game_ids)
   GROUP BY p.player_id, p.team_id, p.game_id, p.game_year, p.is_on_key, p.type_lineup;

  GET DIAGNOSTICS inserted_count = ROW_COUNT;
  RETURN inserted_count;
END;
$function$;
