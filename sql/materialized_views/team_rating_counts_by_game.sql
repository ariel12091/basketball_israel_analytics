-- basketball_test.team_rating_counts_by_game: a TABLE, what Team Ratings sums
-- outside a clutch window. Definition: compute_team_rating_counts_by_game()
-- (sql/functions/); refreshed per game from etl/etl_full.R Phase 4.
DROP TABLE IF EXISTS basketball_test.team_rating_counts_by_game;
CREATE TABLE basketball_test.team_rating_counts_by_game AS
SELECT * FROM basketball_test.compute_team_rating_counts_by_game(NULL::int4[]);
CREATE UNIQUE INDEX idx_trc_pk ON basketball_test.team_rating_counts_by_game USING btree (game_id, team_id, type_lineup, own_starters, opp_starters) NULLS NOT DISTINCT;
ANALYZE basketball_test.team_rating_counts_by_game;
