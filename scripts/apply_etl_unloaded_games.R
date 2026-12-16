# Create basketball_test.etl_unloaded_games
# (sql/migrations/2026-12-16_etl_unloaded_games.sql): the games the ETL
# rolled back, which the web Game Logs shows as "Not loaded yet".
#
# Dry run by default: one transaction, the checks, then ROLLBACK. Set
# CONFIRM_UNLOADED_GAMES=1 to COMMIT. Then re-run scripts/apply_db_security.R
# (CONFIRM_DB_SECURITY_APPLY=1) so app_readonly gets SELECT and its RLS policy.
#
# Checks: the table exists with the expected columns, and an insert, upsert
# and delete by the ETL's own statements (etl/lineup_coverage.R) behave.

confirm_apply <- identical(Sys.getenv("CONFIRM_UNLOADED_GAMES", "0"), "1")
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
source("etl/lineup_coverage.R")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))

sql <- paste(readLines("sql/migrations/2026-12-16_etl_unloaded_games.sql", warn = FALSE),
             collapse = "\n")
invisible(dbExecute(con, "BEGIN"))
ok <- FALSE
tryCatch({
  dbExecute(con, sql, immediate = TRUE)
  cols <- dbGetQuery(con, "SELECT column_name FROM information_schema.columns
    WHERE table_schema = 'basketball_test' AND table_name = 'etl_unloaded_games'
    ORDER BY ordinal_position")$column_name
  want <- c("game_id", "game_year", "game_date", "gn", "game_type", "home_team_id",
            "away_team_id", "reason", "first_failed_at", "last_failed_at")
  stopifnot(identical(cols, want))

  # The ETL's statements, on a game id no real game uses.
  sched <- data.frame(game_id = -474L, game_year = 2027L, game_date = as.Date("2026-12-14"),
                      gn = 9L, game_type = 5L, pbp_team1 = 12L, pbp_team2 = 5L)
  record_unloaded_game(con, "basketball_test", sched, "first reason")
  record_unloaded_game(con, "basketball_test", sched, "second reason")
  got <- dbGetQuery(con, "SELECT reason, home_team_id, away_team_id,
      last_failed_at >= first_failed_at AS ordered
    FROM basketball_test.etl_unloaded_games WHERE game_id = -474")
  stopifnot(nrow(got) == 1L, got$reason == "second reason",
            got$home_team_id == 12, got$away_team_id == 5, isTRUE(got$ordered))
  clear_unloaded_games(con, "basketball_test", c(-474L, 999999L))
  stopifnot(dbGetQuery(con, "SELECT count(*) AS n FROM basketball_test.etl_unloaded_games
    WHERE game_id = -474")$n == 0)
  message("checks passed: columns, insert, upsert, delete")
  ok <- TRUE
}, error = function(e) message("FAILED: ", conditionMessage(e)))

if (ok && confirm_apply) {
  dbExecute(con, "COMMIT")
  message("COMMITTED. Next: CONFIRM_DB_SECURITY_APPLY=1 Rscript scripts/apply_db_security.R")
} else {
  dbExecute(con, "ROLLBACK")
  message(if (ok) "Dry run: rolled back. Set CONFIRM_UNLOADED_GAMES=1 to commit." else "Rolled back.")
}
