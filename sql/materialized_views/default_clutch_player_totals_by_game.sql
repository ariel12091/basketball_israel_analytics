-- Do not rebuild this table from this file on the live database (review minor
-- M9, 2026-12-25). Since the player rating, every game goes through
-- player_rating_plays, so this one statement walks the whole history in one
-- transaction: tens of minutes, and a statement of that size restarted
-- Postgres on 2026-12-23. Refresh games with the table's refresh_*_for_games()
-- function (the ETL does, in Phase 4), or build a copy 60 games per
-- transaction as scripts/apply_player_rating.R does.

DROP TABLE IF EXISTS basketball_test.default_clutch_player_totals_by_game;

CREATE TABLE basketball_test.default_clutch_player_totals_by_game AS
SELECT *
FROM basketball_test.compute_player_traditional_by_game(NULL::int4[], TRUE);

CREATE UNIQUE INDEX default_clutch_player_totals_by_game_pk
  ON basketball_test.default_clutch_player_totals_by_game
  (game_year, game_id, team_id, player_id);

CREATE INDEX default_clutch_player_totals_by_game_filter_idx
  ON basketball_test.default_clutch_player_totals_by_game
  (game_year, team_id, game_id, player_id);

ANALYZE basketball_test.default_clutch_player_totals_by_game;
