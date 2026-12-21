-- Player On/Off counts per game, without the starters split.
--
-- player_four_factors_by_game holds a row per starters combination (about 10x the
-- rows). The filtered On/Off readers (onoff_compute, four_factors_dashboard_compute)
-- sum this table unless a starters filter is set. Both tables are written by
-- refresh_player_four_factors_by_game_for_games. scripts/apply_onoff_totals.R.
DROP TABLE IF EXISTS basketball_test.player_onoff_totals_by_game;
CREATE TABLE basketball_test.player_onoff_totals_by_game (
  player_id integer NOT NULL, team_id integer NOT NULL, game_id integer NOT NULL,
  game_year integer NOT NULL, is_on_key integer NOT NULL,
  type_lineup text, total_points numeric, total_poss bigint,
  ts_poss_count bigint, oreb_count bigint, oreb_opportunities bigint,
  tov_count bigint, steal_count bigint, deflection_count bigint,
  total_ft_attempts bigint, total_fga bigint, total_fgm bigint,
  total_fg3_made bigint, player_ts_poss_count bigint, player_tov_count bigint,
  minutes numeric, fg2_made integer, fg2_att integer, fg3_made integer,
  fg3_att integer, layup_made integer, layup_att integer, dunk_made integer,
  dunk_att integer, c3_made integer, c3_att integer, c3_known_att integer,
  onoff_minutes numeric,
  -- The detailed table has rows without a type_lineup; they are kept as they are.
  UNIQUE NULLS NOT DISTINCT (game_id, team_id, player_id, is_on_key, type_lineup)
);
SELECT basketball_test.refresh_player_onoff_totals_by_game_for_games(NULL::int4[]);
ANALYZE basketball_test.player_onoff_totals_by_game;
