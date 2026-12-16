-- Games the nightly ETL tried to load and rolled back, for the web Game Logs'
-- "Not loaded yet" rows (docs/shared_definitions.md, "Game not loaded").
-- A rolled-back game leaves no row anywhere else, not even in schedule, so
-- etl_full() writes this row outside the game's transaction and deletes it in
-- the run that publishes the game.
-- Applied by scripts/apply_etl_unloaded_games.R (dry run by default).

CREATE TABLE IF NOT EXISTS basketball_test.etl_unloaded_games (
  game_id         integer     PRIMARY KEY,
  game_year       integer     NOT NULL,
  game_date       date,
  gn              integer,
  game_type       integer,
  -- PBP/roster team ids, as final_schedule_mv.team_id; home is the
  -- schedule's team1.
  home_team_id    integer     NOT NULL,
  away_team_id    integer     NOT NULL,
  -- rolled_back_game_row()'s sentence (etl/lineup_coverage.R).
  reason          text        NOT NULL,
  first_failed_at timestamptz NOT NULL DEFAULT now(),
  last_failed_at  timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE basketball_test.etl_unloaded_games IS
  'Games the ETL rolled back; written and cleared by etl_full(), read by the web Game Logs.';
